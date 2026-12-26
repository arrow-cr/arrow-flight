require "./support"

private alias Flight = Arrow::Flight
private alias Support = FlightSpecSupport

# Keeps uploads as a whole, as services do that only implement `#do_put`.
private class CollectingService < ScriptedFlightService
  getter rows = [] of Int32

  def do_put(descriptor : Flight::FlightDescriptor, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Flight::PutResult
    batches.each { |batch| @rows << batch.row_count; batch.release }
    Flight::PutResult.new
  end
end

private def act(client : Flight::FlightClient, type : String) : String
  String.new(client.do_action(Flight::Action.new(type)).first.body)
end

private def attempt(client : Flight::FlightClient) : String | Exception
  act(client, "wait")
rescue ex
  ex
end

private def upload(client : Flight::FlightClient, pool : Arrow::MemoryPool, batches : Int32, rows : Int32) : Nil
  client.do_put(
    Flight::FlightDescriptor.for_path(["t"]),
    Arrow::ArrayBatchStream.new(Support::SCHEMA, Array.new(batches) { Support.int_batch(rows, pool) })
  )
end

# Service whose "wait" action blocks until `proceed` is closed.
private def waiting_service(started : Channel(Nil), proceed : Channel(Nil), cancellable : Bool = false) : ScriptedFlightService
  service = ScriptedFlightService.new
  service.action = ->(action : Flight::Action) do
    if action.type == "wait"
      started.send(nil)
      if cancellable
        token = Flight::RequestContext.current.not_nil!.cancellation
        loop { token.check!; sleep 1.millisecond }
      else
        proceed.receive?
      end
    end
    [Flight::ActionResult.new(action.type.to_slice)]
  end
  service
end

describe Flight::FlightServer do
  describe "#stop with a drain_timeout" do
    it "serves the running RPCs to their end and refuses new ones" do
      with_checked_pool do |pool|
        started, proceed = Channel(Nil).new(1), Channel(Nil).new
        Support.with_flight(pool, waiting_service(started, proceed)) do |client, server|
          idle = Flight::FlightClient.connect("127.0.0.1", server.port)
          act(idle, "x").should eq("x")
          result = Channel(String | Exception).new(1)
          spawn { result.send(attempt(client)) }
          started.receive
          stopped = Channel(Bool).new(1)
          spawn { stopped.send(server.stop(drain_timeout: 20.seconds)) }
          [client, idle].each do |connected|
            Support.wait_until do
              act(connected, "late")
              false
            rescue Flight::RpcError | IO::Error
              true
            end.should be_true
          end
          select
          when stopped.receive then fail "stopped while an RPC was running"
          when timeout(30.milliseconds)
          end
          proceed.close
          result.receive.should eq("wait")
          stopped.receive.should be_true
          server.connection_count.should eq(0)
          idle.close
        end
      end
    end

    it "returns at once without RPCs" do
      with_checked_pool do |pool|
        Support.with_flight(pool, ScriptedFlightService.new) do |_, server|
          started = Time.instant
          server.stop(drain_timeout: 20.seconds).should be_true
          (Time.instant - started).should be < 10.seconds
          server.stop(drain_timeout: 20.seconds).should be_true
        end
      end
    end

    it "cancels RPCs that take longer and waits for their handlers" do
      with_checked_pool do |pool|
        started, proceed = Channel(Nil).new(1), Channel(Nil).new
        Support.with_flight(pool, waiting_service(started, proceed, cancellable: true)) do |client, server|
          result = Channel(String | Exception).new(1)
          spawn { result.send(attempt(client)) }
          started.receive
          server.stop(drain_timeout: 20.milliseconds).should be_true
          result.receive.should be_a(Exception)
        end
      end
    end

    it "reports handlers that ignore their cancellation" do
      with_checked_pool do |pool|
        started, proceed = Channel(Nil).new(1), Channel(Nil).new
        Support.with_flight(pool, waiting_service(started, proceed)) do |client, server|
          result = Channel(String | Exception).new(1)
          spawn { result.send(attempt(client)) }
          started.receive
          server.stop(drain_timeout: 1.millisecond).should be_false
          proceed.close
          result.receive.should be_a(Exception)
          Support.wait_until { server.stop(drain_timeout: 0.seconds) }.should be_true
        end
      end
    end
  end

  it "releases its port when stopped before it was started" do
    server = Flight::FlightServer.new(ScriptedFlightService.new)
    server.stop
    TCPServer.new("127.0.0.1", server.port, reuse_port: false).close
  end

  it "limits connections and collected uploads by default" do
    server = Flight::FlightServer.new(ScriptedFlightService.new)
    server.max_connections.should eq(2048)
    server.max_put_bytes.should eq(1 << 30)
    server.stop
  end

  it "refuses uploads that a service would have to keep beyond max_put_bytes" do
    with_checked_pool do |pool|
      service = CollectingService.new
      Support.with_flight(pool, service, max_put_bytes: 100_000_i64) do |client, _|
        upload(client, pool, 10, 1000)
        service.rows.should eq([1000] * 10)
        error = expect_raises(Flight::RpcError, /max_put_bytes/) { upload(client, pool, 13, 1000) }
        error.code.should eq(8)
        # Batches without data cost memory too
        expect_raises(Flight::RpcError, /max_put_bytes/) { upload(client, pool, 100, 0) }
        service.rows.size.should eq(10)

        total = 0
        service.put = ->(reader : Flight::FlightDataReader, _results : Flight::PutResultWriter) do
          reader.each_batch { |batch| total += batch.row_count; batch.release }
          nil
        end
        upload(client, pool, 50, 1000)
        total.should eq(50_000)
      end
      Support.with_flight(pool, service = CollectingService.new, max_put_bytes: nil) do |client, _|
        upload(client, pool, 100, 0)
        service.rows.size.should eq(100)
      end
    end
  end
end
