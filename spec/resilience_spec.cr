require "./exercise"
require "./fault_proxy"

private alias Flight = Arrow::Flight
private alias Support = FlightSpecSupport
private alias Faults = FaultProxy::Faults

private def with_proxy(pool : Arrow::MemoryPool, faults : Int32, Symbol -> Faults, client = NamedTuple.new, server = NamedTuple.new, &)
  Support.with_flight(pool, FlightExercise.service(pool), **server) do |_, flight_server|
    proxy = FaultProxy.new(flight_server.port, &faults)
    begin
      flight_client = Flight::FlightClient.connect("127.0.0.1", proxy.port, **client)
      begin
        yield flight_client, flight_server, proxy
      ensure
        flight_client.close
      end
    ensure
      proxy.close
    end
  end
end

describe "Arrow Flight on a bad network" do
  it "gets everything right when data arrives late and in pieces" do
    with_checked_pool do |pool|
      faults = ->(_index : Int32, _direction : Symbol) { Faults.new(delay: 200.microseconds, piece: 700) }
      with_proxy(pool, faults) do |client, server|
        done = Channel(Exception?).new
        8.times do |worker|
          spawn do
            random = Random.new(worker)
            6.times { |i| FlightExercise.call(client, (worker + i) % FlightExercise::KINDS, random.rand(1..4), random.rand(1..400), pool) }
            done.send(nil)
          rescue ex
            done.send(ex)
          end
        end
        8.times { done.receive.should be_nil }
        server.total_connections.should eq(2)
      end
    end
  end

  it "survives connections being reset at any point" do
    with_checked_pool do |pool|
      random = Random.new(5)
      # Every connection is reset sooner or later, in either direction
      faults = ->(index : Int32, direction : Symbol) do
        if index.even? == (direction == :upload)
          Faults.new(piece: 3000, reset_after: random.rand(1_i64..30_000_i64))
        else
          Faults.new
        end
      end
      # The kernel may drop a reset, leaving the connection looking open
      limits = {keepalive_interval: 200.milliseconds, keepalive_timeout: 1.second}
      with_proxy(pool, faults, client: limits, server: limits) do |client, server, proxy|
        failures = 0
        100.times do |i|
          20.times do |attempt|
            FlightExercise.call(client, i % FlightExercise::KINDS, 3, 300, pool)
            break
          rescue ex : IO::Error | Flight::RpcError
            raise ex if attempt == 19
            failures += 1
          end
        end
        failures.should be > 10
        proxy.connections.get.should be > 20
        Support.wait_until { server.connection_count <= 2 }.should be_true
      end
    end
  end

  it "notices on both sides that nothing arrives any more" do
    with_checked_pool do |pool|
      faults = ->(index : Int32, _direction : Symbol) { index == 0 ? Faults.new(silent_after: 20_000_i64) : Faults.new }
      limits = {keepalive_interval: 60.milliseconds, keepalive_timeout: 150.milliseconds}
      with_proxy(pool, faults, client: limits, server: limits) do |client, server|
        started = Time.instant
        expect_raises(IO::Error) { FlightExercise.call(client, 0, 10, 10_000, pool) }
        (Time.instant - started).should be < 5.seconds
        FlightExercise.call(client, 0, 10, 10_000, pool)
        Support.wait_until { server.connection_count <= 2 }.should be_true
      end
    end
  end
end
