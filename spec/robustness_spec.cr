require "./raw_peer"
require "./spec_helper"

private alias H2 = Arrow::Flight::H2Grpc
private alias Flight = Arrow::Flight

private INT_SCHEMA = Arrow::Schema.new([Arrow::Field.new("v", Arrow::DataType.int64, nullable: false)])

# Message(Schema) and Message(DictionaryBatch) headers written by pyarrow for a
# `dictionary<values=int32, indices=int32>` column.
private DICT_SCHEMA_HEADER = "1000000000000a000c000600050008000a0000000001040004000000bcffffff0400000001000000140000001000180008000600" +
                             "07000c00100014001000000000000102140000003c0000001c000000040000000000000001000000640000000800080000000400" +
                             "0800000004000000f4ffffff000000012000000008000c0008000700080000000000000120000000"
private DICT_BATCH_HEADER = "14000000000000000c0014000600050008000c000c0000000002040014000000080000000000000008000a000000040008000000" +
                            "1000000000000a0018000c00040008000a0000003c0000001000000002000000000000000000000002000000000000000000000000" +
                            "0000000000000000000000000000000800000000000000000000000100000002000000000000000000000000000000"

private def int_batch(rows : Int32, pool : Arrow::MemoryPool) : Arrow::RecordBatch
  Arrow::RecordBatch.new(INT_SCHEMA, [
    Arrow::Int64Array.from_values(Array(Int64).new(rows, &.to_i64), pool: pool),
  ] of Arrow::ColumnArray)
end

# Generates `count` batches of `rows` rows, optionally pausing before each one.
private class GeneratorStream
  include Arrow::BatchStream
  getter schema : Arrow::Schema = INT_SCHEMA
  getter closed = Atomic(Int32).new(0)

  def initialize(@count : Int32, @rows : Int32, @pool : Arrow::MemoryPool, @delay : Time::Span? = nil)
  end

  def next_batch : Arrow::RecordBatch?
    return nil if @count == 0
    @delay.try { |d| sleep d }
    @count -= 1
    int_batch(@rows, @pool)
  end

  def close : Nil
    @closed.add(1)
  end
end

private class StubService
  include Flight::FlightService

  # Holds back "gated" calls until it is closed.
  class_property gate = Channel(Nil).new

  # "gated" calls that have started, are running, and the most that ran at once.
  class_getter started = Atomic(Int32).new(0)
  class_getter running = Atomic(Int32).new(0)
  class_getter peak = Atomic(Int32).new(0)

  def self.reset_gate : Channel(Nil)
    @@started.set(0)
    @@peak.set(0)
    @@gate = Channel(Nil).new
  end

  def initialize(@pool : Arrow::MemoryPool)
  end

  def get_flight_info(descriptor : Flight::FlightDescriptor) : Flight::FlightInfo
    case name = descriptor.path.first?
    when "unsupported" then raise Arrow::UnsupportedError.new("not here")
    when "argument"    then raise ArgumentError.new("bad argument")
    when "timeout"     then raise Arrow::TimeoutError.new("too slow")
    when "message"     then raise Arrow::Error.new("ünïcode 100%\nsecond line")
    when "long"        then raise Arrow::Error.new("x" * 100_000)
    when "large"       then Flight::FlightInfo.new(Bytes.new(50_000, 7_u8), descriptor)
    when "slow"
      sleep 300.milliseconds
      Flight::FlightInfo.new(Bytes.empty, descriptor)
    when "gated"
      @@peak.max(@@running.add(1) + 1)
      @@started.add(1)
      @@gate.receive?
      @@running.sub(1)
      Flight::FlightInfo.new(Bytes.empty, descriptor)
    else
      Flight::FlightInfo.new(name.to_s.to_slice, descriptor)
    end
  end

  def list_flights(criteria : Flight::Criteria) : Array(Flight::FlightInfo)
    [] of Flight::FlightInfo
  end

  def list_actions : Array(Flight::ActionType)
    [Flight::ActionType.new("echo", "Echoes the body"), Flight::ActionType.new("slow", "")]
  end

  # Ticket format: "count:rows:delay_ms". Returning more than one stream type makes the server
  # call its stream through a virtual receiver, as real services do.
  def do_get(ticket : Flight::Ticket) : Arrow::BatchStream
    return Arrow::ArrayBatchStream.new(INT_SCHEMA) if ticket.ticket.empty?
    count, rows, delay = String.new(ticket.ticket).split(':').map(&.to_i)
    GeneratorStream.new(count, rows, @pool, delay > 0 ? delay.milliseconds : nil)
  end

  def do_put(descriptor : Flight::FlightDescriptor, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Flight::PutResult
    rows = batches.sum(&.row_count)
    batches.each(&.release)
    Flight::PutResult.new(rows.to_s.to_slice)
  end

  def do_action(action : Flight::Action) : Array(Flight::ActionResult)
    sleep 5.milliseconds if action.type == "slow"
    [Flight::ActionResult.new(action.body)]
  end
end

private def with_server(pool : Arrow::MemoryPool, **options, &)
  ctx = Fiber::ExecutionContext::Parallel.new("flight-robustness", maximum: 4)
  server = Flight::FlightServer.new(StubService.new(pool), **options, port: 0, pool: pool, exec_ctx: ctx)
  server.start
  begin
    yield server
  ensure
    server.stop
  end
end

private def with_client(server : Flight::FlightServer, **options, &)
  client = Flight::FlightClient.connect("127.0.0.1", server.port, **options)
  begin
    yield client
  ensure
    client.close
  end
end

private def wait_until(limit : Time::Span = 5.seconds, &) : Bool
  deadline = Time.instant + limit
  until yield
    return false if Time.instant > deadline
    sleep 2.milliseconds
  end
  true
end

private def with_raw_peer(port : Int32, **options, &)
  RawPeer.open(port, **options) { |peer| yield peer }
end

# Uploads `messages`, returning the resulting gRPC status.
private def put_messages(server : Flight::FlightServer, messages : Array({Bytes, Bytes})) : String?
  with_raw_peer(server.port) do |peer|
    data = IO::Memory.new
    messages.each do |header, body|
      data.write(H2.encode_grpc_message(Flight::FlightData.new(data_header: header, data_body: body).to_proto))
    end
    peer.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, 1_u32, peer.headers(Flight::PATH_DO_PUT))
    peer.frame(H2::FRAME_DATA, H2::FLAG_END_STREAM, 1_u32, data.to_slice)
    peer.await_status(1_u32)
  end
end

private def put_messages(headers : Enumerable(String)) : String?
  status = nil
  with_checked_pool do |pool|
    with_server(pool) do |server|
      status = put_messages(server, headers.map { |header| {header.hexbytes, Bytes.new(8)} }.to_a)
    end
  end
  status
end

# Accepts one connection on a loopback listener and hands it to the block after the
# HTTP/2 preface; `FlightClient`s under test connect to the yielded port.
private def with_fake_server(handler : TCPSocket ->, &)
  listener = TCPServer.new("127.0.0.1", 0)
  spawn do
    if socket = listener.accept?
      begin
        socket.read_fully(Bytes.new(H2::PREFACE.size))
        H2.write_settings(socket)
        handler.call(socket)
      rescue IO::Error
      ensure
        socket.close
      end
    end
  end
  begin
    yield listener.local_address.port
  ensure
    listener.close
  end
end

private def await_request(socket : TCPSocket) : UInt32
  while frame = H2.read_frame(socket)
    return frame.stream_id if frame.stream_id != 0_u32 && frame.end_stream?
  end
  raise IO::EOFError.new
end

private def respond_ok(socket : TCPSocket, stream_id : UInt32, message : Bytes) : Nil
  H2.write_frame(socket, H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, stream_id, H2::Hpack.encode_headers([{":status", "200"}]))
  H2.write_grpc_message(socket, stream_id, message)
  H2.write_frame(socket, H2::FRAME_HEADERS, H2::FLAG_END_HEADERS | H2::FLAG_END_STREAM, stream_id, H2::Hpack.encode_headers([{"grpc-status", "0"}]))
end

class Arrow::Flight::FlightClient
  # Runs `receive?` with a deadline that has passed by the time the response, queued just
  # before it, can be observed.
  def self.spec_receive_past_deadline
    receiver = Arrow::Flight::H2Grpc::InboundStream.new(1024, 1024)
    spawn do
      sleep 10.milliseconds
      receiver.finish("0")
    end
    done = Channel(Bool).new(1)
    spawn do
      done.send(begin
        !receiver.receive?(20.milliseconds).nil?
      rescue IO::TimeoutError
        false
      end)
    end
    Fiber.yield
    # Keep the scheduler busy until both timers are due, as on an overloaded host
    busy_until = Time.instant + 40.milliseconds
    while Time.instant < busy_until
    end
    done.receive
  end

  def spec_next_stream_id=(@next_stream_id : UInt32)
  end
end

describe "Arrow Flight robustness" do
  describe "HPACK decoding" do
    it "rejects malformed header blocks instead of looping, desynchronizing, or dropping fields" do
      {
        "82ff8080800f"       => /index/,    # indexed field far beyond the tables
        "80"                 => /index/,    # index 0 is reserved
        "be"                 => /index/,    # empty dynamic table
        "0f7f00"             => /index/,    # literal with unknown name index
        "00ff8080808008"     => /overflow/, # negative Int32 string length (used to rewind forever)
        "00ffffffffff0761"   => /overflow/,
        "007f80808080808001" => /overflow/,
        "3fe21f"             => /table size/, # 4097 > advertised SETTINGS_HEADER_TABLE_SIZE
        "0005616263"         => /EOF/,
      }.each do |hex, message|
        expect_raises(H2::CompressionError, message) { H2::Hpack::Decoder.new.decode(hex.hexbytes) }
      end
    end

    it "bounds the decoded header list even when dynamic table references amplify it" do
      block = IO::Memory.new
      block.write(H2::Hpack.encode_headers([] of {String, String}))
      block.write_byte(0x40_u8)
      block.write_byte(1_u8)
      block << 'x'
      block.write(Bytes[0x7f, 0xa1, 0x1e]) # 4000-byte value
      block << "y" * 4000
      1000.times { block.write_byte(0xbe_u8) }
      expect_raises(H2::ResourceLimitError) { H2::Hpack::Decoder.new.decode(block.to_slice) }
    end
  end

  describe "grpc-message encoding" do
    it "round-trips arbitrary text as printable ASCII and truncates overlong messages" do
      text = "ünïcode 100%\nsecond \u0001 line"
      encoded = H2.encode_grpc_message_text(text)
      encoded.to_slice.all? { |b| b >= 0x20 && b <= 0x7e }.should be_true
      H2.decode_grpc_message_text(encoded).should eq(text)
      H2.encode_grpc_message_text("plain").should eq("plain")
      H2.decode_grpc_message_text("50% %zz %4").should eq("50% %zz %4")
      H2.encode_grpc_message_text("é" * 100_000).bytesize.should be <= H2::MAX_GRPC_MESSAGE_BYTES + 3
    end
  end

  describe "ConnectionWriter" do
    it "keeps no state for late frames on finished streams" do
      writer = H2::ConnectionWriter.new(IO::Memory.new)
      writer.register_stream(1_u32)
      writer.on_window_update(1_u32, 100_u32)
      writer.stream_send_window(1_u32).should eq(65_635)
      writer.finish_stream(1_u32)
      writer.on_window_update(1_u32, 100_u32)
      writer.stream_send_window(1_u32).should eq(65_535)
      writer.on_stream_reset(1_u32)
      writer.stream_reset?(1_u32).should be_false
    end

    it "never returns a buffer to the pool twice" do
      buf = H2::BufferPool.checkout
      H2::BufferPool.checkin(buf)
      H2::BufferPool.checkin(buf)
      taken = Array.new(H2::BufferPool::MAX_POOLED + 1) { H2::BufferPool.checkout }
      taken.uniq(&.object_id).size.should eq(taken.size)
      taken.each { |b| H2::BufferPool.checkin(b) }
    end
  end

  describe "FlightServer" do
    it "does not corrupt pooled buffers when clients cancel DoGet streams" do
      with_checked_pool do |pool|
        with_server(pool) do |server|
          with_client(server) do |client|
            8.times do
              stream = client.do_get(Flight::Ticket.new("1000:10:1"), pool)
              stream.next_batch.not_nil!.release
              stream.close
            end
            wait_until { pool.live_allocations == 0 }.should be_true
            sleep 20.milliseconds

            # Every pooled buffer must have exactly one owner
            taken = Array.new(H2::BufferPool::MAX_POOLED) { H2::BufferPool.checkout }
            taken.uniq(&.object_id).size.should eq(taken.size)
            taken.each { |b| H2::BufferPool.checkin(b) }

            results = Channel(Bool).new
            100.times do |i|
              spawn do
                body = "payload-#{i}".to_slice
                results.send(client.do_action(Flight::Action.new("echo", body))[0].body == body)
              end
            end
            100.times { results.receive.should be_true }
          end
        end
      end
    end

    it "keeps reading frames while a GetFlightInfo handler or its response is blocked" do
      with_checked_pool do |pool|
        with_server(pool) do |server|
          with_client(server) do |client|
            slow = Channel(Nil).new
            spawn { client.get_flight_info(Flight::FlightDescriptor.for_path(["slow"])); slow.send(nil) }
            sleep 30.milliseconds
            started = Time.instant
            client.do_action(Flight::Action.new("echo", "x".to_slice)).size.should eq(1)
            (Time.instant - started).should be < 200.milliseconds
            slow.receive
          end

          # The 50 KB response exceeds this peer's 8 KiB stream window, so it only completes if
          # the server still processes WINDOW_UPDATE frames.
          with_raw_peer(server.port, initial_window: 8192_u32) do |peer|
            peer.info(1_u32, "large")
            received = 0
            status = peer.read_until do |f|
              if f.type == H2::FRAME_DATA
                received += f.payload.size
                H2.write_window_update(peer.socket, 1_u32, f.payload.size.to_u32)
                nil
              elsif f.type == H2::FRAME_HEADERS
                peer.decoder.decode(f.payload)["grpc-status"]?
              end
            end
            status.should eq("0")
            received.should be > 50_000
          end
        end
      end
    end

    it "ignores the peer's encoder table size when decoding and survives any legal value" do
      with_checked_pool do |pool|
        with_server(pool) do |server|
          with_raw_peer(server.port) do |peer|
            # Dynamic table entry 62 = {"x-id", "1"}, added before SETTINGS_HEADER_TABLE_SIZE=0
            block = peer.headers(Flight::PATH_GET_FLIGHT_INFO) + Bytes[0x40, 4, 'x'.ord, '-'.ord, 'i'.ord, 'd'.ord, 1, '1'.ord]
            message = H2.encode_grpc_message(Flight::FlightDescriptor.for_path(["a"]).to_proto)
            peer.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, 1_u32, block)
            peer.frame(H2::FRAME_DATA, H2::FLAG_END_STREAM, 1_u32, message)
            peer.await_status(1_u32).should eq("0")

            H2.write_settings(peer.socket, header_table_size: 0_u32)
            H2.write_settings(peer.socket, header_table_size: UInt32::MAX)
            peer.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, 3_u32, peer.headers(Flight::PATH_GET_FLIGHT_INFO) + Bytes[0xbe])
            peer.frame(H2::FRAME_DATA, H2::FLAG_END_STREAM, 3_u32, message)
            peer.await_status(3_u32).should eq("0")
          end
        end
      end
    end

    it "answers protocol violations with GOAWAY and the matching error code" do
      with_checked_pool do |pool|
        with_server(pool) do |server|
          path = Flight::PATH_DO_ACTION
          cases = {
            "bad HPACK"           => {H2::ERR_COMPRESSION_ERROR, ->(p : RawPeer) { p.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, 1_u32, Bytes[0xbe]) }},
            "even stream id"      => {H2::ERR_PROTOCOL_ERROR, ->(p : RawPeer) { p.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, 2_u32, p.headers(path)) }},
            "reused stream id"    => {H2::ERR_PROTOCOL_ERROR, ->(p : RawPeer) { 2.times { p.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, 1_u32, p.headers(path)) } }},
            "DATA on idle stream" => {H2::ERR_PROTOCOL_ERROR, ->(p : RawPeer) { p.frame(H2::FRAME_DATA, 0_u8, 5_u32, Bytes[1]) }},
            "stray CONTINUATION"  => {H2::ERR_PROTOCOL_ERROR, ->(p : RawPeer) { p.frame(H2::FRAME_CONTINUATION, 0_u8, 1_u32, Bytes[1]) }},
            "interleaved HEADERS" => {H2::ERR_PROTOCOL_ERROR, ->(p : RawPeer) { p.frame(H2::FRAME_HEADERS, 0_u8, 1_u32, p.headers(path)); p.frame(H2::FRAME_PING, 0_u8, 0_u32, Bytes.new(8)) }},
            "short PING"          => {H2::ERR_FRAME_SIZE_ERROR, ->(p : RawPeer) { p.frame(H2::FRAME_PING, 0_u8, 0_u32, Bytes.new(3)) }},
            "ragged SETTINGS"     => {H2::ERR_FRAME_SIZE_ERROR, ->(p : RawPeer) { p.frame(H2::FRAME_SETTINGS, 0_u8, 0_u32, Bytes.new(5)) }},
            "short RST_STREAM"    => {H2::ERR_FRAME_SIZE_ERROR, ->(p : RawPeer) { p.frame(H2::FRAME_RST_STREAM, 0_u8, 1_u32, Bytes.new(3)) }},
            "over-padded HEADERS" => {H2::ERR_PROTOCOL_ERROR, ->(p : RawPeer) { p.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS | H2::FLAG_PADDED, 1_u32, Bytes[9, 1]) }},
            "zero WINDOW_UPDATE"  => {H2::ERR_PROTOCOL_ERROR, ->(p : RawPeer) { p.frame(H2::FRAME_WINDOW_UPDATE, 0_u8, 0_u32, Bytes.new(4)) }},
            "window overflow"     => {H2::ERR_FLOW_CONTROL_ERROR, ->(p : RawPeer) { p.frame(H2::FRAME_WINDOW_UPDATE, 0_u8, 0_u32, Bytes[0x7f, 0xff, 0xff, 0xff]) }},
            "CONTINUATION flood"  => {H2::ERR_ENHANCE_YOUR_CALM, ->(p : RawPeer) {
              p.frame(H2::FRAME_HEADERS, 0_u8, 1_u32, p.headers(path))
              17.times { p.frame(H2::FRAME_CONTINUATION, 0_u8, 1_u32, Bytes.new(16_384)) }
            }},
          }
          cases.each do |name, (code, attack)|
            with_raw_peer(server.port) do |peer|
              attack.call(peer) rescue nil
              {name, peer.await_goaway}.should eq({name, code})
            end
          end

          with_client(server) { |client| client.list_actions.size.should eq(2) }
        end
      end
    end

    it "closes connections that were reset before they could be set up" do
      with_checked_pool do |pool|
        with_server(pool) do |server|
          before = Dir.children("/dev/fd").size
          200.times do
            socket = TCPSocket.new("127.0.0.1", server.port)
            socket.linger = 0 # RST on close
            socket.close
          end
          wait_until { server.total_connections == 200 }.should be_true
          wait_until { Dir.children("/dev/fd").size <= before + 5 }.should be_true
        end
      end
    end

    it "disconnects a peer that floods PINGs without reading the replies" do
      with_checked_pool do |pool|
        with_server(pool) do |server|
          with_raw_peer(server.port) do |peer|
            pings = IO::Memory.new
            1000.times { H2.write_frame(pings, H2::FRAME_PING, 0_u8, 0_u32, Bytes.new(8)) }
            expect_raises(IO::Error) do
              4000.times { peer.socket.write(pings.to_slice); peer.socket.flush }
            end
          end
        end
      end
    end

    it "bounds the handlers a rapid-reset client can start and then recovers" do
      with_checked_pool do |pool|
        with_server(pool, max_concurrent_streams: 4_u32) do |server|
          with_raw_peer(server.port) do |peer|
            refused = 0
            gate = StubService.reset_gate
            100.times do |i|
              sid = (i * 2 + 1).to_u32
              peer.info(sid, "gated")
              # A call that is reset before its handler starts never occupies one
              wait_until { StubService.started.get == i + 1 }.should be_true if i < 8
              peer.frame(H2::FRAME_RST_STREAM, 0_u8, sid, Bytes[0, 0, 0, 8])
            end
            peer.frame(H2::FRAME_PING, 0_u8, 0_u32, Bytes.new(8))
            peer.read_until do |f|
              refused += 1 if f.type == H2::FRAME_RST_STREAM
              f.type == H2::FRAME_PING && f.ack?
            end
            StubService.started.get.should eq(8)
            refused.should eq(92)
            gate.close
            wait_until { StubService.running.get == 0 }.should be_true
            sleep 50.milliseconds
            peer.info(1001_u32, "a")
            peer.await_status(1001_u32).should eq("0")
          ensure
            StubService.gate.close
          end
        end
      end
    end

    it "never runs more handlers at once than allowed during a burst of resets" do
      with_checked_pool do |pool|
        with_server(pool, max_concurrent_streams: 4_u32) do |server|
          with_raw_peer(server.port) do |peer|
            StubService.reset_gate
            1000.times do |i|
              sid = (i * 2 + 1).to_u32
              peer.info(sid, "gated")
              peer.frame(H2::FRAME_RST_STREAM, 0_u8, sid, Bytes[0, 0, 0, 8])
            end
            peer.frame(H2::FRAME_PING, 0_u8, 0_u32, Bytes.new(8))
            peer.read_until { |f| f.type == H2::FRAME_PING && f.ack? }
            StubService.peak.get.should be <= 8
          ensure
            StubService.gate.close
          end
        end
      end
    end

    it "maps errors to gRPC status codes with readable messages" do
      with_checked_pool do |pool|
        with_server(pool) do |server|
          with_client(server) do |client|
            {
              "unsupported" => {12, "not here"},
              "argument"    => {3, "bad argument"},
              "timeout"     => {4, "too slow"},
              "message"     => {13, "ünïcode 100%\nsecond line"},
            }.each do |name, (code, details)|
              error = expect_raises(Flight::RpcError) do
                client.get_flight_info(Flight::FlightDescriptor.for_path([name]))
              end
              {error.code, error.details}.should eq({code, details})
            end
            error = expect_raises(Flight::RpcError) { client.get_flight_info(Flight::FlightDescriptor.for_path(["long"])) }
            error.details.bytesize.should be < 8192
          end
        end
      end
    end

    it "accepts a DoPut that carries a command but no schema" do
      with_checked_pool do |pool|
        with_server(pool) do |server|
          with_raw_peer(server.port) do |peer|
            # As sent by the Go Flight SQL client for CommandStatementUpdate
            descriptor = Flight::FlightDescriptor.new(Flight::DescriptorType::Cmd, "update".to_slice, [] of String)
            peer.call(1_u32, Flight::PATH_DO_PUT, Flight::FlightData.new(descriptor: descriptor).to_proto)
            peer.await_status(1_u32).should eq("0")
          end
        end
      end
    end

    it "lists actions" do
      with_checked_pool do |pool|
        with_server(pool) do |server|
          with_client(server) do |client|
            client.list_actions.map { |a| {a.type, a.description} }.should eq([{"echo", "Echoes the body"}, {"slow", ""}])
          end
        end
      end
    end

    it "reads the dictionaries that pyarrow sends" do
      put_messages({DICT_SCHEMA_HEADER, DICT_BATCH_HEADER, DICT_BATCH_HEADER}).should eq("0")
    end

    it "rejects a dictionary that comes before the schema" do
      put_messages({DICT_BATCH_HEADER}).should eq("13")
    end

    it "bounds the memory of the dictionaries of a connection" do
      schema = Arrow::Schema.new([Arrow::Field.new("d", Arrow::DataType.dictionary(Arrow::DataType.int32, Arrow::DataType.int32))])
      with_checked_pool do |pool|
        with_server(pool, max_connection_bytes: 100_000_i64, max_message_bytes: 50_000, max_decompressed_bytes: 50_000) do |server|
          with_client(server) do |client|
            put = client.start_put(Flight::FlightDescriptor.for_path(["x"]), pool)
            error = expect_raises(Arrow::Error) do
              put.begin(schema, Arrow::IPC::WriteOptions.new(dictionary_update: :delta))
              200.times do |i|
                values = Arrow::Int32Array.from_values(Array.new(100 * (i + 1), &.itself), pool: pool)
                keys = Arrow::Int32Array.from_values([0], pool: pool)
                batch = Arrow::RecordBatch.new(schema, [Arrow::DictionaryArray.new(keys, values)] of Arrow::ColumnArray)
                begin
                  put.write(batch)
                ensure
                  batch.release
                end
              end
              put.finish
            end
            error.message.to_s.should contain("memory limit")
            put.close
          end
        end
      end
    end

    it "rejects a compressed body that claims more than the limit before allocating it" do
      batch = int_batch(1000, Arrow::MemoryPool.default)
      header, body = Arrow::IPC.encode_record_batch_parts(batch, compression: :zstd)
      batch.release
      IO::ByteFormat::LittleEndian.encode(2_000_000_i64, body[0, 8])
      schema = Flight::WireCodec.encode_flight_schema_header(INT_SCHEMA)
      with_checked_pool do |pool|
        with_server(pool, max_decompressed_bytes: 1_000_000, max_message_bytes: 1_000_000) do |server|
          put_messages(server, [{schema, Bytes.empty}, {header, body}]).should eq("8")
        end
      end
    end
  end

  describe "FlightClient" do
    it "sends the :authority pseudo-header required by gRPC servers" do
      captured = Channel(Hash(String, String)).new(1)
      handler = ->(socket : TCPSocket) do
        while frame = H2.read_frame(socket)
          if frame.type == H2::FRAME_HEADERS
            captured.send(H2::Hpack.decode_headers(frame.payload))
            respond_ok(socket, frame.stream_id, Bytes.empty)
          end
        end
      end
      with_fake_server(handler) do |port|
        client = Flight::FlightClient.connect("127.0.0.1", port)
        client.do_action(Flight::Action.new("x"))
        captured.receive[":authority"]?.should eq("127.0.0.1:#{port}")
        client.close
      end
    end

    it "prefers a response that arrived over a read timeout that expired meanwhile" do
      Flight::FlightClient.spec_receive_past_deadline.should be_true
    end

    it "moves large uploads and downloads over one connection without deadlocking" do
      with_checked_pool do |pool|
        with_server(pool) do |server|
          with_client(server) do |client|
            results = Channel(Int64 | Exception).new
            2.times do
              spawn do
                rows = 0_i64
                client.do_get(Flight::Ticket.new("40:131072:0"), pool).each_batch { |b| rows += b.row_count; b.release }
                results.send(rows)
              rescue ex
                results.send(ex)
              end
              spawn do
                put = client.do_put(Flight::FlightDescriptor.for_path(["t"]), GeneratorStream.new(40, 131_072, pool), pool)
                results.send(String.new(put[0].app_metadata).to_i64)
              rescue ex
                results.send(ex)
              end
            end
            4.times do
              select
              when rows = results.receive
                rows.should eq(40 * 131_072)
              when timeout(20.seconds)
                fail "connection deadlocked"
              end
            end
          end
        end
      end
    end

    it "queues RPCs beyond the server's concurrent stream limit" do
      with_checked_pool do |pool|
        with_server(pool, max_concurrent_streams: 3_u32) do |server|
          with_client(server) do |client|
            results = Channel(String).new
            150.times do |i|
              spawn do
                results.send(String.new(client.do_action(Flight::Action.new("slow", i.to_s.to_slice))[0].body))
              rescue ex
                results.send(ex.message.to_s)
              end
            end
            Array.new(150) { results.receive.to_i? }.compact.sort!.should eq((0...150).to_a)
          end
        end
      end
    end

    it "lets active streams finish after GOAWAY and refuses new ones" do
      handler = ->(socket : TCPSocket) do
        sid = await_request(socket)
        H2.write_goaway(socket, sid)
        sleep 20.milliseconds
        respond_ok(socket, sid, Flight::ActionResult.new("done".to_slice).to_proto)
        sleep 1.second
      end
      with_fake_server(handler) do |port|
        client = Flight::FlightClient.connect("127.0.0.1", port, read_timeout: 5.seconds)
        client.do_action(Flight::Action.new("x"))[0].body.should eq("done".to_slice)
        client.healthy?.should be_false
        expect_raises(IO::Error) { client.do_action(Flight::Action.new("x")) }
        client.close
      end
    end

    it "closes its socket once the server disconnects" do
      handler = ->(_socket : TCPSocket) { }
      with_fake_server(handler) do |port|
        socket = TCPSocket.new("127.0.0.1", port)
        client = Flight::FlightClient.new(socket)
        wait_until { client.closed? && socket.closed? }.should be_true
        client.close
      end
    end

    it "reports the server's status when an upload is rejected midway, and closes the input" do
      with_checked_pool do |pool|
        handler = ->(socket : TCPSocket) do
          while frame = H2.read_frame(socket)
            break if frame.type == H2::FRAME_DATA
          end
          trailers = H2::Hpack.encode_headers([{":status", "200"}, {"grpc-status", "7"}, {"grpc-message", "read only"}])
          H2.write_frame(socket, H2::FRAME_HEADERS, H2::FLAG_END_HEADERS | H2::FLAG_END_STREAM, 1_u32, trailers)
          # Never grants window again; the client must not wait for it
          sleep 2.seconds
        end
        with_fake_server(handler) do |port|
          client = Flight::FlightClient.connect("127.0.0.1", port, write_timeout: 10.seconds)
          input = GeneratorStream.new(1000, 131_072, pool)
          error = expect_raises(Flight::RpcError, /read only/) do
            client.do_put(Flight::FlightDescriptor.for_path(["t"]), input, pool)
          end
          error.code.should eq(7)
          input.closed.get.should be > 0
          client.close
        end
      end
    end

    it "releases the stream when the DoGet schema cannot be decoded" do
      handler = ->(socket : TCPSocket) do
        sid = await_request(socket)
        respond_ok(socket, sid, Flight::FlightData.new(data_header: Bytes.new(64, 0xAB_u8)).to_proto)
        sleep 200.milliseconds
      end
      with_fake_server(handler) do |port|
        client = Flight::FlightClient.connect("127.0.0.1", port)
        closed = 0
        expect_raises(Exception) do
          client.do_get(Flight::Ticket.new("x"), on_close: -> { closed += 1; nil })
        end
        closed.should eq(1)
        client.close
      end
    end

    it "reports non-gRPC HTTP responses" do
      handler = ->(socket : TCPSocket) do
        sid = await_request(socket)
        H2.write_frame(socket, H2::FRAME_HEADERS, H2::FLAG_END_HEADERS | H2::FLAG_END_STREAM, sid, H2::Hpack.encode_headers([{":status", "503"}]))
        sleep 200.milliseconds
      end
      with_fake_server(handler) do |port|
        client = Flight::FlightClient.connect("127.0.0.1", port)
        error = expect_raises(Flight::RpcError, /HTTP status 503/) { client.do_action(Flight::Action.new("x")) }
        error.code.should eq(14)
        client.close
      end
    end

    it "asks for a new connection once HTTP/2 stream IDs are exhausted" do
      with_checked_pool do |pool|
        with_server(pool) do |server|
          with_client(server, reconnect: false) do |client|
            client.spec_next_stream_id = 0x7FFF_FFFF_u32
            client.do_action(Flight::Action.new("echo", "x".to_slice)).size.should eq(1)
            client.healthy?.should be_false
            expect_raises(IO::Error) { client.do_action(Flight::Action.new("echo", "x".to_slice)) }
          end
          with_client(server) do |client|
            client.spec_next_stream_id = 0x7FFF_FFFF_u32
            2.times { client.do_action(Flight::Action.new("echo", "x".to_slice)).size.should eq(1) }
            client.healthy?.should be_true
          end
        end
      end
    end
  end

  describe "protobuf decoding" do
    it "raises Arrow::Error for hostile lengths, enums, and timestamps" do
      {"12ffffffff7f", "ffffffffffffffffff01", "c23effffffffffffffffff01", "12ffffffff07"}.each do |hex|
        expect_raises(Arrow::Error) { Flight::WireCodec.parse_flight_data_slices(hex.hexbytes) }
      end
      expect_raises(Arrow::Error) { Flight::Protobuf.decode_timestamp("08ffffffffffffffff7f".hexbytes) }
      # proto3 enums are open: unknown values must not make the message undecodable
      Flight::FlightDescriptor.from_proto("0809".hexbytes).type.unknown?.should be_true
      Flight::CancelFlightInfoResult.from_proto("0809".hexbytes).status.unspecified?.should be_true
    end
  end
end
