require "./exercise"

private alias Flight = Arrow::Flight
private alias H2 = Arrow::Flight::H2Grpc
private alias Support = FlightSpecSupport

# Runs the block in `count` fibers of a new execution context, and raises what they raise.
private def in_other_context(count : Int32, &block : Int32 ->) : Nil
  context = Fiber::ExecutionContext::Parallel.new("flight-spec-callers", maximum: 4)
  done = Channel(Exception?).new
  count.times do |index|
    context.spawn do
      block.call(index)
      done.send(nil)
    rescue ex
      done.send(ex)
    end
  end
  failures = Array.new(count) { done.receive }.compact
  failures.first?.try { |ex| raise ex }
end

# Accepts a connection, permits it to send as much as it likes, and reads none of it.
private def accept_without_reading(listener : TCPServer) : TCPSocket
  peer = listener.accept
  H2.write_settings(peer, initial_window: 100_000_000_u32)
  H2.write_window_update(peer, 0_u32, 100_000_000_u32)
  peer.flush
  peer
end

describe "Arrow Flight across execution contexts" do
  {"plain" => false, "TLS" => true}.each do |name, tls|
    it "sends more than the socket takes at once from a context the #{name} client was not made in" do
      with_checked_pool do |pool|
        server_tls = tls ? Support.server_tls : nil
        client_tls = tls ? Support.client_tls : nil
        Support.with_flight(pool, FlightExercise.service(pool), client: {tls_context: client_tls}, tls_context: server_tls) do |client, _|
          2.times do
            in_other_context(6) { |index| FlightExercise.call(client, 1 + index % 2, 6, 150_000, pool) }
            # Back in the context of the connection
            FlightExercise.call(client, 1, 6, 150_000, pool)
          end
        end
      end
    end
  end

  it "waits to send in the isolated context the client was made in" do
    listener = TCPServer.new("127.0.0.1", 0)
    outcome = Channel(Exception?).new
    made = Channel(Flight::FlightClient).new
    Fiber::ExecutionContext::Isolated.new("flight-spec-isolated") do
      client = Flight::FlightClient.connect("127.0.0.1", listener.local_address.port, reconnect: false)
      sleep 20.milliseconds # lets the client wait for the server
      made.send(client)
      client.do_action(Flight::Action.new("big", Bytes.new(8_000_000)))
      outcome.send(nil)
    rescue ex
      outcome.send(ex)
    end
    peer = accept_without_reading(listener)
    client = made.receive
    sleep 50.milliseconds
    client.close
    outcome.receive.should be_a(Arrow::Error)
    peer.close
    listener.close
  end

  it "lets handlers send from a context of their own" do
    with_checked_pool do |pool|
      service = FlightExercise.service(pool)
      service.exchange = ->(reader : Flight::FlightDataReader, writer : Flight::FlightDataWriter) do
        batch = reader.next_batch.not_nil!
        in_other_context(1) { 8.times { writer.write(batch) } }
        batch.release
      end
      Support.with_flight(pool, service) do |client, _|
        exchange = client.do_exchange(Flight::FlightDescriptor.for_command("x"), pool)
        batch = Support.int_batch(300_000, pool)
        exchange.write(batch)
        batch.release
        sleep 20.milliseconds
        received = 0
        while answer = exchange.reader.next_batch
          received += answer.row_count
          answer.release
        end
        received.should eq(2_400_000)
        exchange.close
      end
    end
  end

  it "closes a connection whose sender is stuck in another context" do
    listener = TCPServer.new("127.0.0.1", 0)
    client = Flight::FlightClient.connect("127.0.0.1", listener.local_address.port, reconnect: false)
    peer = accept_without_reading(listener)
    outcome = Channel(Exception?).new
    context = Fiber::ExecutionContext::Parallel.new("flight-spec-sender", maximum: 1)
    context.spawn do
      client.do_action(Flight::Action.new("big", Bytes.new(8_000_000)))
      outcome.send(nil)
    rescue ex
      outcome.send(ex)
    end
    sleep 50.milliseconds
    client.close
    outcome.receive.should be_a(Arrow::Error)
    # The peer sees the end, so no descriptor stayed open
    peer.read_timeout = 5.seconds
    buffer = Bytes.new(65_536)
    begin
      while peer.read(buffer) > 0
      end
    rescue ex : IO::Error
      ex.should_not be_a(IO::TimeoutError)
    end
    peer.close
    listener.close
  end
end
