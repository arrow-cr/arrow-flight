require "./support"
require "./raw_peer"

private alias H2 = Arrow::Flight::H2Grpc
private alias Support = FlightSpecSupport

# Client whose reading fiber stops between noticing the end of the connection and telling the RPCs.
private class InterruptedClient < Arrow::Flight::FlightClient
  getter resume = Channel(Nil).new

  private def fail_all_streams(ex : Exception) : Nil
    @resume.receive?
    super
  end
end

# Transport of a client whose server executes the request, and is gone before the client's write
# has returned.
private class ExecutingTransport < IO
  getter executed = 0
  property client : Arrow::Flight::FlightClient?
  # Sent instead of closing the connection without a word.
  property farewell : Bytes?
  @ended = Channel(Nil).new(1)
  @incoming = IO::Memory.new
  @request = IO::Memory.new

  def read(slice : Bytes) : Int32
    @ended.receive? if @incoming.pos == @incoming.size
    @incoming.read(slice)
  end

  def write(slice : Bytes) : Nil
    @request.write(slice)
  end

  def flush
    return unless client = @client
    return if @executed > 0 || !String.new(@request.to_slice).includes?("insert")
    @executed += 1
    if bytes = @farewell
      @incoming.write(bytes)
      @incoming.rewind
      @ended.send(nil)
    end
    @ended.close
    until client.closed?
      Fiber.yield
    end
  end
end

private class RefusingServer
  getter port : Int32
  getter uploads = [] of Array(Int64)

  # Serves one RPC per connection, then refuses the next one with `RST_STREAM`.
  def initialize(@pool : Arrow::MemoryPool)
    @server = TCPServer.new("127.0.0.1", 0)
    @port = @server.local_address.port
    spawn do
      while socket = @server.accept?
        connection = socket
        spawn { serve(connection) }
      end
    end
  end

  def close : Nil
    @server.close
  end

  private def serve(socket : TCPSocket) : Nil
    socket.read_fully(Bytes.new(H2::PREFACE.size))
    H2.write_settings(socket)
    served = 0
    data = Hash(UInt32, IO::Memory).new { |hash, id| hash[id] = IO::Memory.new }
    while frame = H2.read_frame(socket)
      case frame.type
      when H2::FRAME_SETTINGS
        H2.write_settings_ack(socket) unless frame.ack?
      when H2::FRAME_DATA
        next if served > 1
        data[frame.stream_id].write(H2.strip_data_payload(frame))
        next unless frame.end_stream?
        record(data[frame.stream_id])
        H2.write_frame(socket, H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, frame.stream_id, Arrow::Flight::FlightServer::DEFAULT_RESP_HEADERS_BYTES)
        H2.write_frame(socket, H2::FRAME_HEADERS, H2::FLAG_END_HEADERS | H2::FLAG_END_STREAM, frame.stream_id, Arrow::Flight::FlightServer::OK_TRAILERS_BYTES)
      when H2::FRAME_HEADERS
        served += 1
        H2.write_rst_stream(socket, frame.stream_id, H2::ERR_REFUSED_STREAM) if served > 1
      end
    end
  rescue IO::Error
  ensure
    socket.close
  end

  private def record(body : IO::Memory) : Nil
    decoder = H2::GrpcMessageDecoder.new
    ipc = nil
    values = [] of Int64
    decoder.push_and_each_message(body.to_slice) do |message|
      data = Arrow::Flight::WireCodec.parse_flight_data(message)
      next if data.header.empty?
      if ipc
        if batch = ipc.decode(data.header, data.body, @pool)
          values.concat(Support.values(batch))
          batch.release
        end
      else
        ipc = Arrow::IPC::MessageDecoder.new(Arrow::Flight::WireCodec.decode_schema(data.header), @pool)
      end
    end
    ipc.try(&.close)
    @uploads << values
  end
end

describe "Arrow Flight repeated RPCs" do
  it "does not call an RPC refused that was sent before the connection ended" do
    transport = ExecutingTransport.new
    client = InterruptedClient.new(transport)
    transport.client = client
    error = expect_raises(IO::Error) { client.do_action(Arrow::Flight::Action.new("insert")) }
    transport.executed.should eq(1)
    error.should_not be_a(Arrow::Flight::FlightClient::RefusedError)
    client.resume.close
    client.close
  end

  it "calls an RPC refused if the server announced that it did not process it" do
    transport = ExecutingTransport.new
    goaway = IO::Memory.new
    H2.write_goaway(goaway, 0_u32, H2::ERR_NO_ERROR)
    transport.farewell = goaway.to_slice
    client = InterruptedClient.new(transport)
    transport.client = client
    client.resume.close
    expect_raises(Arrow::Flight::FlightClient::RefusedError) { client.do_action(Arrow::Flight::Action.new("insert")) }
    client.close
  end

  it "does not repeat an upload whose stream was already consumed" do
    memory = Arrow::MemoryPool.new
    server = RefusingServer.new(memory)
    pool = Arrow::Flight::FlightClientPool.new
    descriptor = Arrow::Flight::FlightDescriptor.for_path(["t"])
    stream = ->(first : Int64) { Arrow::SingleBatchStream.new(Support::SCHEMA, Support.int_batch(3, memory, first)) }
    begin
      first = stream.call(0_i64)
      pool.with_client("127.0.0.1", server.port, &.do_put(descriptor, first))
      # Made within the block, the stream exists for each attempt
      pool.with_client("127.0.0.1", server.port, &.do_put(descriptor, stream.call(10_i64)))
      # Otherwise the second attempt would have nothing left to send, and succeed
      second = stream.call(20_i64)
      expect_raises(Arrow::Flight::FlightClient::RefusedError) do
        pool.with_client("127.0.0.1", server.port, &.do_put(descriptor, second))
      end
      server.uploads.should eq([[0_i64, 1_i64, 2_i64], [10_i64, 11_i64, 12_i64]])
      third = stream.call(30_i64)
      pool.with_client("127.0.0.1", server.port, &.do_put(descriptor, third))
      server.uploads.last.should eq([30_i64, 31_i64, 32_i64])
    ensure
      pool.close
      server.close
    end
    memory.used_bytes.should eq(0)
  end

  it "fails if the response ends in the middle of a message, whatever its status" do
    inbound = H2::InboundStream.new(1024, 1024)
    inbound.push_data_frame(7_u32, Bytes[0, 0, 0, 0, 9, 1, 2], false)
    inbound.finish("0", "")
    inbound.receive?.should be_a(Arrow::Error)

    upload = H2::InboundStream.new(1024, 1024)
    upload.push_data_frame(3_u32, Bytes[0, 0, 0], false)
    upload.finish
    upload.receive?.should be_a(Arrow::Error)

    failed = H2::InboundStream.new(1024, 1024)
    failed.push_data_frame(7_u32, Bytes[0, 0, 0, 0, 9, 1, 2], false)
    failed.finish("13", "broken")
    failed.receive?.should be_a(H2::StreamTrailer)
  end

  it "applies the time limit of a scope to an RPC that waits for its turn" do
    pool = Arrow::MemoryPool.new
    service = ScriptedFlightService.new
    service.get = ->(_t : Arrow::Flight::Ticket) { FlightSpecSupport::EndlessStream.new { Support.int_batch(100_000, pool) }.as(Arrow::BatchStream) }
    executed = Atomic(Int32).new(0)
    service.action = ->(_a : Arrow::Flight::Action) { executed.add(1); [] of Arrow::Flight::ActionResult }
    Support.with_flight(pool, service, max_concurrent_streams: 1_u32) do |client, _server|
      stream = client.do_get(Arrow::Flight::Ticket.new("x"))
      2.times do
        started = Time.instant
        expect_raises(Arrow::TimeoutError) do
          Arrow::Flight::CallScope.new.run(100.milliseconds) { client.do_action(Arrow::Flight::Action.new("x")) }
        end
        (Time.instant - started).should be < 5.seconds
      end
      stream.close
      client.do_action(Arrow::Flight::Action.new("x"))
      executed.get.should eq(1)
    end
    Support.wait_until { pool.used_bytes == 0 }.should be_true
  end
end
