require "./support"

# Service and calls that touch every kind of RPC and check the data that comes back.
module FlightExercise
  extend self

  alias Flight = Arrow::Flight
  alias Support = FlightSpecSupport

  KINDS = 5

  def service(pool : Arrow::MemoryPool) : ScriptedFlightService
    service = ScriptedFlightService.new
    # Ticket "<batches>,<rows>"
    service.get = ->(ticket : Flight::Ticket) do
      batches, rows = String.new(ticket.ticket).split(',').map(&.to_i)
      index = 0
      stream = CountedBatches.new(batches) { Support.int_batch(rows, pool, first: (index += 1).to_i64) }
      stream.as(Arrow::BatchStream)
    end
    service.put = ->(reader : Flight::FlightDataReader, results : Flight::PutResultWriter) do
      sum = 0_i64
      while batch = reader.next_batch
        begin
          sum += Support.values(batch).sum
        ensure
          batch.release
        end
        results.write(Flight::PutResult.new(sum.to_s.to_slice))
      end
    end
    service.exchange = ->(reader : Flight::FlightDataReader, writer : Flight::FlightDataWriter) do
      while chunk = reader.next_chunk
        begin
          writer.write(chunk.batch.not_nil!, chunk.app_metadata)
        ensure
          chunk.release
        end
      end
    end
    service.action = ->(action : Flight::Action) { [Flight::ActionResult.new(action.body)] }
    service
  end

  # Executes an RPC of the given kind. Raises if the answer is wrong, or as the client does.
  def call(client : Flight::FlightClient, kind : Int32, batches : Int32, rows : Int32, pool : Arrow::MemoryPool) : Nil
    case kind
    when 0
      check "get", get(client, batches, rows, pool), Array.new(batches) { |i| {(i + 1).to_i64, rows} }
    when 1
      index = 0
      stream = CountedBatches.new(batches) { Support.int_batch(rows, pool, first: (index += 1).to_i64) }
      results = client.do_put(Flight::FlightDescriptor.for_path(["x"]), stream, pool)
      sums = Array.new(batches) { |i| Array.new(rows) { |row| (i + 1 + row).to_i64 }.sum }.accumulate
      check "put", results.map { |result| String.new(result.app_metadata).to_i64 }, sums
    when 2
      exchange(client, batches, rows, pool)
    when 3
      body = Bytes.new(rows, &.to_u8!)
      check "action", client.do_action(Flight::Action.new("echo", body)).map(&.body), [body]
    else
      # Abandoned in the middle
      stream = client.do_get(Flight::Ticket.new("#{batches + 2},#{rows}"), pool)
      begin
        stream.next_batch.try(&.release)
      ensure
        stream.close
      end
    end
  end

  private def get(client : Flight::FlightClient, batches : Int32, rows : Int32, pool : Arrow::MemoryPool) : Array({Int64, Int32})
    received = [] of {Int64, Int32}
    stream = client.do_get(Flight::Ticket.new("#{batches},#{rows}"), pool)
    begin
      while batch = stream.next_batch
        values = Support.values(batch)
        batch.release
        check "row", values, Array.new(rows) { |i| values[0] + i }
        received << {values[0], values.size}
      end
    ensure
      stream.close
    end
    received
  end

  private def exchange(client : Flight::FlightClient, batches : Int32, rows : Int32, pool : Arrow::MemoryPool) : Nil
    exchange = client.do_exchange(Flight::FlightDescriptor.for_command("echo"), pool)
    begin
      batches.times do |i|
        batch = Support.int_batch(rows, pool, first: i.to_i64)
        begin
          exchange.write(batch, "m#{i}".to_slice)
        ensure
          batch.release
        end
        chunk = exchange.reader.next_chunk || raise "exchange ended early"
        begin
          check "exchange", {String.new(chunk.app_metadata || Bytes.empty), Support.values(chunk.batch.not_nil!)}, {"m#{i}", Array.new(rows) { |row| (i + row).to_i64 }}
        ensure
          chunk.release
        end
      end
      exchange.finish
    ensure
      exchange.close
    end
  end

  private def check(name : String, actual, expected) : Nil
    raise "#{name}: wrong data #{actual.inspect[0, 200]}, expected #{expected.inspect[0, 200]}" unless actual == expected
  end

  # The given number of batches, each made by the block when it is asked for.
  class CountedBatches
    include Arrow::BatchStream

    def initialize(@count : Int32, &@make : -> Arrow::RecordBatch)
    end

    def schema : Arrow::Schema
      Support::SCHEMA
    end

    def next_batch : Arrow::RecordBatch?
      return nil if @count == 0
      @count -= 1
      @make.call
    end

    def close : Nil
      @count = 0
    end
  end
end
