require "./raw_peer"
require "./support"

private alias Flight = Arrow::Flight
private alias H2 = Arrow::Flight::H2Grpc
private alias Support = FlightSpecSupport

private def echo_service : ScriptedFlightService
  service = ScriptedFlightService.new
  service.action = ->(action : Flight::Action) { [Flight::ActionResult.new(action.body)] }
  service.info = ->(descriptor : Flight::FlightDescriptor) { Flight::FlightInfo.new(Bytes.empty, descriptor) }
  service
end

private def echo(client : Flight::FlightClient, text : String = "x") : String
  String.new(client.do_action(Flight::Action.new("echo", text.to_slice))[0].body)
end

private def repeated(count : Int32, & : IO ->) : Bytes
  io = IO::Memory.new
  count.times { yield io }
  io.to_slice
end

private EMPTY_MESSAGE = Bytes.new(5)

private def each_flood(&)
  settings = Bytes[0, 9, 0, 0, 0, 1]
  yield "PING", ->(io : IO) { H2.write_frame(io, H2::FRAME_PING, 0_u8, 0_u32, Bytes.new(8)) }
  yield "SETTINGS", ->(io : IO) { H2.write_frame(io, H2::FRAME_SETTINGS, 0_u8, 0_u32, settings) }
  yield "PRIORITY", ->(io : IO) { H2.write_frame(io, H2::FRAME_PRIORITY, 0_u8, 1_u32, Bytes.new(5)) }
  yield "unknown", ->(io : IO) { H2.write_frame(io, 0x42_u8, 0_u8, 0_u32, Bytes.empty) }
  yield "empty DATA", ->(io : IO) { H2.write_frame(io, H2::FRAME_DATA, 0_u8, 1_u32, Bytes.empty) }
  yield "RST_STREAM", ->(io : IO) { H2.write_frame(io, H2::FRAME_RST_STREAM, 0_u8, 1_u32, Bytes[0, 0, 0, 8]) }
end

describe "Arrow Flight under abuse" do
  each_flood do |name, write|
    it "serves others during a flood of #{name} frames, and ends it" do
      with_checked_pool do |pool|
        service = echo_service
        # A single thread, as programs have by default
        context = Fiber::ExecutionContext::Parallel.new("flight-flood", maximum: 1)
        server = Flight::FlightServer.new(service, pool: pool, exec_ctx: context)
        server.start
        client = Flight::FlightClient.connect("127.0.0.1", server.port, read_timeout: 5.seconds)
        flooders = Array.new(2) { RawPeer.new(server.port) }
        begin
          chunk = repeated(2000) { |io| write.call(io) }
          flooders.each do |peer|
            # Fibers of different threads cannot wait for the same socket
            attackers = Fiber::ExecutionContext::Concurrent.new("flight-flooder")
            peer.call(1_u32, Flight::PATH_DO_ACTION, Flight::Action.new("echo").to_proto)
            attackers.spawn do
              peer.socket.sync = true
              buffer = Bytes.new(65_536)
              attackers.spawn { while (peer.socket.read(buffer) rescue 0) > 0; end }
              begin
                loop { peer.socket.write(chunk) }
              rescue IO::Error
              end
            end
          end
          10.times do
            started = Time.instant
            echo(client).should eq("x")
            (Time.instant - started).should be < 2.seconds
          end
          # The flooders may notice later: macOS can take 5 seconds to wake a writer whose peer is gone
          Support.wait_until { server.total_connections == 3 && server.connection_count == 1 }.should be_true
          echo(client).should eq("x")
        ensure
          flooders.each(&.socket.close)
          client.close
          server.stop
        end
      end
    end
  end

  it "limits the CONTINUATION frames of a header block" do
    with_checked_pool do |pool|
      Support.with_flight(pool, echo_service) do |_client, server|
        RawPeer.open(server.port) do |peer|
          peer.frame(H2::FRAME_HEADERS, 0_u8, 1_u32, peer.headers(Flight::PATH_DO_ACTION))
          peer.socket.write(repeated(5_000) { |io| H2.write_frame(io, H2::FRAME_CONTINUATION, 0_u8, 1_u32, Bytes.empty) })
          peer.socket.flush
          peer.await_goaway.should eq(H2::ERR_ENHANCE_YOUR_CALM)
        end
      end
    end
  end

  it "refuses SETTINGS frames with an absurd number of entries" do
    with_checked_pool do |pool|
      Support.with_flight(pool, echo_service) do |_client, server|
        RawPeer.open(server.port) do |peer|
          peer.frame(H2::FRAME_SETTINGS, 0_u8, 0_u32, Bytes.new(6 * 100_000))
          peer.await_goaway.should eq(H2::ERR_ENHANCE_YOUR_CALM)
        end
      end
    end
  end

  it "forgets streams that are reset before their request is complete" do
    with_checked_pool do |pool|
      Support.with_flight(pool, echo_service) do |_client, server|
        RawPeer.open(server.port) do |peer|
          500.times do |i|
            id = (2 * i + 1).to_u32
            peer.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, id, peer.headers(Flight::PATH_DO_ACTION))
            peer.frame(H2::FRAME_RST_STREAM, 0_u8, id, Bytes[0, 0, 0, 8])
          end
          peer.sync.should be_true
          server.spec_writers.sum(&.spec_tracked_streams).should eq(0)
        end
      end
    end
  end

  it "does not keep a slot for a request that timed out at once" do
    with_checked_pool do |pool|
      Support.with_flight(pool, echo_service, keepalive_timeout: 4.milliseconds) do |_client, server|
        RawPeer.open(server.port) do |peer|
          2000.times do |i|
            id = (2 * i + 1).to_u32
            peer.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, id, peer.headers(Flight::PATH_DO_ACTION, {"grpc-timeout" => "1n"}))
            peer.sync if i % 50 == 0
          end
          Support.wait_until { server.spec_writers.sum(&.spec_tracked_streams) == 0 }.should be_true
          peer.info(5001_u32, "a")
          peer.await_status(5001_u32).should eq("0")
        end
      end
    end
  end

  it "resets requests without a path or with control characters in a header" do
    with_checked_pool do |pool|
      Support.with_flight(pool, echo_service) do |_client, server|
        RawPeer.open(server.port) do |peer|
          pathless = H2::Hpack.encode_headers([{":method", "POST"}, {":scheme", "http"}])
          peer.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS | H2::FLAG_END_STREAM, 1_u32, pathless)
          peer.await_reset(1_u32).should eq(H2::ERR_PROTOCOL_ERROR)
          {"x\r\ny" => "a", "x" => "a\r\nauthorization: b", "z" => "\0", "X" => "a"}.each_with_index(1) do |(name, value), i|
            peer.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, 2_u32 * i + 1, peer.headers(Flight::PATH_DO_ACTION, {name => value}))
            peer.await_reset(2_u32 * i + 1).should eq(H2::ERR_PROTOCOL_ERROR)
          end
          peer.info(21_u32, "a")
          peer.await_status(21_u32).should eq("0")
        end
      end
    end
  end

  it "ends connections that ignore the connection's flow-control window, and streams that ignore theirs" do
    with_checked_pool do |pool|
      gate = Channel(Nil).new
      service = echo_service
      service.put = ->(reader : Flight::FlightDataReader, _results : Flight::PutResultWriter) do
        gate.receive?
        while chunk = reader.next_chunk
          chunk.release
        end
      end
      Support.with_flight(pool, service, initial_window: 100_000_u32) do |_client, server|
        payload = H2.encode_grpc_message(Flight::FlightData.new(app_metadata: Bytes.new(15_990)).to_proto)
        RawPeer.open(server.port) do |peer|
          peer.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, 1_u32, peer.headers(Flight::PATH_DO_PUT))
          # The connection window is replenished, but nobody takes the messages of the stream
          7.times { peer.frame(H2::FRAME_DATA, 0_u8, 1_u32, payload); peer.sync }
          gate.close
          peer.await_status(1_u32).should eq("13")
          peer.info(3_u32, "a")
          peer.await_status(3_u32).should eq("0")
        end
        budget = H2::ReceiveBudget.new(1000_u32, 5_i64, ->(_bytes : UInt32) { nil })
        budget.adjust_queued(10)
        65.times { budget.on_data_frame(1000_u32) }
        expect_raises(H2::FlowControlError) { budget.on_data_frame(1000_u32) }
      end
    ensure
      gate.try(&.close)
    end
  end

  it "accounts for what small and empty messages occupy in memory" do
    granted = 0
    budget = H2::ReceiveBudget.new(1000_u32, 100_000_i64, ->(bytes : UInt32) { granted += bytes; nil })
    stream = H2::InboundStream.new(1000, 1000, budget: budget)
    empties = Bytes.new(5 * 2000)
    stream.push_data_frame(empties.size.to_u32, empties, false)
    budget.on_data_frame(empties.size.to_u32)
    granted.should eq(0)
    budget.buffered_bytes.should be > 100_000
    2000.times { stream.receive?.as(H2::PooledMessage).release }
    granted.should eq(empties.size)
    budget.buffered_bytes.should eq(0)

    # Many small messages do not take a native buffer each
    one = H2.encode_grpc_message(Bytes.new(100, 7_u8))
    many = repeated(1000) { |io| io.write(one) }
    stream.push_data_frame(many.size.to_u32, many, false)
    budget.buffered_bytes.should be < 400_000
    1000.times do
      message = stream.receive?.as(H2::PooledMessage)
      message.bytes.should eq(Bytes.new(100, 7_u8))
      message.release
    end
    stream.cancel_and_drain
    budget.buffered_bytes.should eq(0)
  end

  it "expands compressed messages one at a time, when they are taken" do
    {"gzip", "zstd"}.each do |encoding|
      budget = H2::ReceiveBudget.new(65_535_u32, 50_000_000_i64, ->(_bytes : UInt32) { nil })
      stream = H2::InboundStream.new(1_000_000, 10_000_000, encoding: encoding, budget: budget)
      message = H2.encode_grpc_message(Bytes.new(8_000_000), compression: encoding)
      message.size.should be < 50_000
      100.times { stream.push_data_frame(1_u32, message, false) }
      budget.buffered_bytes.should be < 100_000_000 # not 800 MB
      100.times do
        taken = stream.receive?.as(H2::PooledMessage)
        taken.size.should eq(8_000_000)
        taken.release
      end
      # Neither oversized nor broken messages reach the consumer
      stream.push_data_frame(1_u32, H2.encode_grpc_message(Bytes.new(10_000_001), compression: encoding), false)
      stream.receive?.should be_a(H2::MessageTooLargeError)
      stream.cancel_and_drain
      budget.buffered_bytes.should eq(0)
    end
  end

  it "ends a DoGet whose message cannot be decompressed, on both sides" do
    with_checked_pool do |pool|
      closed = Channel(Nil).new(1)
      service = echo_service
      service.exchange = ->(reader : Flight::FlightDataReader, _writer : Flight::FlightDataWriter) do
        reader.next_chunk
        nil
    ensure
      closed.send(nil)
      end
      Support.with_flight(pool, service) do |client, server|
        RawPeer.open(server.port) do |peer|
          peer.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, 1_u32, peer.headers(Flight::PATH_DO_EXCHANGE, {"grpc-encoding" => "zstd"}))
          peer.frame(H2::FRAME_DATA, 0_u8, 1_u32, Bytes[1, 0, 0, 0, 4, 1, 2, 3, 4])
          peer.await_status(1_u32).should eq("13")
          closed.receive
        end
        echo(client).should eq("x")
      end
    end
  end

  it "limits the duration of a handshake" do
    with_checked_pool do |pool|
      service = echo_service
      ended = Channel(Exception).new(1)
      service.shake = ->(stream : Flight::HandshakeStream) do
        stream.read
        nil
    rescue ex
      ended.send(ex)
      raise ex
      end
      Support.with_flight(pool, service, request_timeout: 50.milliseconds) do |_client, server|
        RawPeer.open(server.port) do |peer|
          peer.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, 1_u32, peer.headers(Flight::PATH_HANDSHAKE))
          peer.await_status(1_u32).should eq("4")
          ended.receive.should be_a(Arrow::TimeoutError)
        end
      end
    end
  end

  it "ends a call whose client grants no flow-control window at the deadline" do
    with_checked_pool do |pool|
      done = Channel(Nil).new(1)
      service = echo_service
      service.exchange = ->(_reader : Flight::FlightDataReader, writer : Flight::FlightDataWriter) do
        loop { writer.write_metadata(Bytes.new(1000)) }
    ensure
      done.send(nil)
      end
      Support.with_flight(pool, service) do |_client, server|
        RawPeer.open(server.port, initial_window: 0_u32) do |peer|
          peer.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, 1_u32, peer.headers(Flight::PATH_DO_EXCHANGE, {"grpc-timeout" => "100m"}))
          peer.await_status(1_u32).should eq("4")
          select
          when done.receive
          when timeout(5.seconds)
            fail "The handler still runs"
          end
        end
      end
    end
  end

  it "serves others while many clients are half open, slow, or grant no window" do
    with_checked_pool do |pool|
      service = echo_service
      service.get = ->(_ticket : Flight::Ticket) { Support::EndlessStream.new { Support.int_batch(10_000, pool) }.as(Arrow::BatchStream) }
      Support.with_flight(pool, service, handshake_timeout: 300.milliseconds) do |client, server|
        silent = Array.new(50) { TCPSocket.new("127.0.0.1", server.port) }
        slow = Array.new(50) { RawPeer.new(server.port) }
        blocked = Array.new(20) { RawPeer.new(server.port, initial_window: 0_u32) }
        begin
          slow.each do |peer|
            peer.frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, 1_u32, peer.headers(Flight::PATH_DO_ACTION))
            # Half a frame
            peer.socket.write(Bytes[0, 0, 100, 0, 0, 0])
            peer.socket.flush
          end
          blocked.each do |peer|
            10.times { |i| peer.call(2_u32 * i + 1, Flight::PATH_DO_GET, Flight::Ticket.new("x").to_proto) }
          end
          20.times do
            started = Time.instant
            echo(client).should eq("x")
            (Time.instant - started).should be < 1.second
          end
          silent.each do |socket|
            socket.read_timeout = 5.seconds
            (socket.read(Bytes.new(1)) rescue 0).should eq(0)
          end
          server.connection_count.should eq(71)
        ensure
          silent.each(&.close)
          (slow + blocked).each(&.socket.close)
        end
        Support.wait_until { server.connection_count == 1 }.should be_true
        echo(client).should eq("x")
      end
    end
  end

  it "keeps running through cancellation at any stage of a call" do
    with_checked_pool do |pool|
      service = echo_service
      service.get = ->(_ticket : Flight::Ticket) { Support::EndlessStream.new { Support.int_batch(5_000, pool) }.as(Arrow::BatchStream) }
      service.put = ->(reader : Flight::FlightDataReader, results : Flight::PutResultWriter) do
        while chunk = reader.next_chunk
          chunk.release
          results.write(Flight::PutResult.new("ok".to_slice))
        end
      end
      Support.with_flight(pool, service) do |client, server|
        batch = Support.int_batch(5_000, pool)
        begin
          40.times do |i|
            delay = (i * 50).microseconds
            [
              -> { client.do_get(Flight::Ticket.new("x")).each_batch(&.release); nil },
              -> {
                put = client.start_put(Flight::FlightDescriptor.for_path(["p"]))
                begin
                  loop { put.write(batch); put.read_result? }
                ensure
                  put.close
                end
                nil
              },
              -> { loop { echo(client) } },
            ].each do |operation|
              scope = Flight::CallScope.new
              spawn { sleep delay; scope.cancel }
              expect_raises(Arrow::CancelledError) { scope.run { operation.call } }
            end
          end
        ensure
          batch.release
        end
        echo(client).should eq("x")
        Support.wait_until { server.spec_writers.sum(&.spec_tracked_streams) == 0 }.should be_true
        client.spec_open_streams.should eq(0)
      end
    end
  end
end

class Arrow::Flight::FlightServer
  # Writers of the open connections.
  def spec_writers : Array(H2Grpc::ConnectionWriter)
    @connections_mutex.synchronize { @connections.compact_map(&.spec_writer) }
  end

  private class Connection
    def spec_writer : H2Grpc::ConnectionWriter?
      @writer
    end
  end
end

class Arrow::Flight::FlightClient
  def spec_open_streams : Int32
    @streams.size + writer.spec_tracked_streams
  end
end

class Arrow::Flight::H2Grpc::ConnectionWriter
  def spec_tracked_streams : Int32
    @fc_mutex.synchronize { @stream_windows.size + @reset_streams.size + @open_streams.size }
  end
end
