require "./support"

private alias Flight = Arrow::Flight
private alias Support = FlightSpecSupport

private def echo_exchange
  ->(reader : Flight::FlightDataReader, writer : Flight::FlightDataWriter) do
    while chunk = reader.next_chunk
      begin
        if batch = chunk.batch
          writer.write(batch, chunk.app_metadata)
        elsif metadata = chunk.app_metadata
          writer.write_metadata(metadata)
        end
      ensure
        chunk.release
      end
    end
  end
end

describe "Arrow Flight data streams" do
  describe "DoExchange" do
    it "answers every message before the next one is sent" do
      with_checked_pool do |pool|
        service = ScriptedFlightService.new
        service.exchange = echo_exchange
        Support.with_flight(pool, service) do |client, _|
          exchange = client.do_exchange(Flight::FlightDescriptor.for_command("echo"), pool)
          5.times do |i|
            batch = Support.int_batch(3, pool, first: i.to_i64)
            exchange.write(batch, "m#{i}".to_slice)
            batch.release
            chunk = exchange.reader.next_chunk.not_nil!
            Support.values(chunk.batch.not_nil!).should eq([i, i + 1, i + 2])
            chunk.app_metadata.should eq("m#{i}".to_slice)
            chunk.release

            exchange.write_metadata("only #{i}".to_slice)
            chunk = exchange.reader.next_chunk.not_nil!
            chunk.metadata_only?.should be_true
            chunk.app_metadata.should eq("only #{i}".to_slice)
          end
          exchange.finish
          exchange.completed?.should be_true
          exchange.close
        end
      end
    end

    it "lets the server speak first, knowing the descriptor" do
      with_checked_pool do |pool|
        service = ScriptedFlightService.new
        service.exchange = ->(reader : Flight::FlightDataReader, writer : Flight::FlightDataWriter) do
          writer.write_metadata(reader.descriptor.cmd)
          reader.next_chunk.should be_nil
          reader.schema?.should be_nil
        end
        Support.with_flight(pool, service) do |client, _|
          exchange = client.do_exchange(Flight::FlightDescriptor.for_command("hello"), pool)
          exchange.reader.next_chunk.not_nil!.app_metadata.should eq("hello".to_slice)
          exchange.finish
          exchange.close
        end
      end
    end

    it "streams both ways at once with more data than any buffer holds" do
      with_checked_pool do |pool|
        service = ScriptedFlightService.new
        service.exchange = echo_exchange
        Support.with_flight(pool, service, client: {initial_window: 65_535_u32}, initial_window: 65_535_u32) do |client, _|
          exchange = client.do_exchange(Flight::FlightDescriptor.for_command("echo"), pool)
          failure = Channel(Exception?).new(1)
          spawn do
            batch = Support.int_batch(10_000, pool)
            begin
              60.times { exchange.write(batch) }
              exchange.done_writing
              failure.send(nil)
            rescue ex
              failure.send(ex)
            ensure
              batch.release
            end
          end
          rows = 0
          while batch = exchange.reader.next_batch
            rows += batch.row_count
            batch.release
          end
          failure.receive.should be_nil
          rows.should eq(600_000)
          exchange.close
        end
      end
    end

    it "reports a server error to both the reading and the writing side" do
      with_checked_pool do |pool|
        service = ScriptedFlightService.new
        service.exchange = ->(_reader : Flight::FlightDataReader, _writer : Flight::FlightDataWriter) do
          raise ArgumentError.new("cannot transform")
        end
        Support.with_flight(pool, service) do |client, _|
          exchange = client.do_exchange(Flight::FlightDescriptor.for_command("x"), pool)
          expect_raises(Flight::RpcError, /cannot transform/) { exchange.reader.next_chunk }
          batch = Support.int_batch(100_000, pool)
          expect_raises(Flight::RpcError, /cannot transform/) { 100.times { exchange.write(batch) } }
          batch.release
          exchange.close
        end
      end
    end

    it "is unimplemented unless the service overrides it" do
      with_checked_pool do |pool|
        Support.with_flight(pool, ScriptedFlightService.new) do |client, _|
          exchange = client.do_exchange(Flight::FlightDescriptor.for_command("x"), pool)
          error = expect_raises(Flight::RpcError) { exchange.finish }
          error.code.should eq(12)
          exchange.close
        end
      end
    end

    it "cancels the server's handler when the client gives up" do
      with_checked_pool do |pool|
        ended = Channel(Exception).new(1)
        service = ScriptedFlightService.new
        service.exchange = ->(reader : Flight::FlightDataReader, _writer : Flight::FlightDataWriter) do
          begin
            reader.drain
          rescue ex
            ended.send(ex)
            raise ex
          end
        end
        Support.with_flight(pool, service) do |client, _|
          client.do_exchange(Flight::FlightDescriptor.for_command("x"), pool).close
          ended.receive.should be_a(Arrow::CancelledError)
        end
      end
    end
  end

  describe "DoPut" do
    it "hands batches to the service while the client is still sending, and acknowledges them" do
      with_checked_pool do |pool|
        service = ScriptedFlightService.new
        service.put = ->(reader : Flight::FlightDataReader, results : Flight::PutResultWriter) do
          reader.descriptor.path.should eq(["t"])
          rows = 0
          while chunk = reader.next_chunk
            rows += chunk.batch.try(&.row_count) || 0
            results.write("#{rows} #{String.new(chunk.app_metadata || "-".to_slice)}".to_slice)
            chunk.release
          end
        end
        Support.with_flight(pool, service) do |client, _|
          put = client.start_put(Flight::FlightDescriptor.for_path(["t"]), pool)
          batch = Support.int_batch(10, pool)
          put.write(batch)
          String.new(put.read_result?.not_nil!.app_metadata).should eq("10 -")
          put.write(batch, "tag".to_slice)
          String.new(put.read_result?.not_nil!.app_metadata).should eq("20 tag")
          put.write_metadata("alone".to_slice)
          put.finish.map { |result| String.new(result.app_metadata) }.should eq(["20 alone"])
          put.close
          batch.release
        end
      end
    end

    it "makes the client wait for a slow service instead of buffering the upload" do
      with_checked_pool do |pool|
        gate = Channel(Nil).new
        service = ScriptedFlightService.new
        rows = 0
        service.put = ->(reader : Flight::FlightDataReader, results : Flight::PutResultWriter) do
          gate.receive
          while batch = reader.next_batch
            rows += batch.row_count
            batch.release
          end
          results.write("done".to_slice)
        end
        Support.with_flight(pool, service, initial_window: 65_535_u32) do |client, _|
          put = client.start_put(Flight::FlightDescriptor.for_path(["t"]), pool)
          sent = Atomic(Int32).new(0)
          spawn do
            batch = Support.int_batch(10_000, pool)
            50.times { put.write(batch); sent.add(1) }
            batch.release
            put.done_writing
          end
          Support.wait_until(200.milliseconds) { sent.get > 3 }.should be_false
          # The client's own copy, nothing of the upload
          pool.used_bytes.should be < 200_000
          gate.send(nil)
          put.read_result?.should_not be_nil
          put.read_result?.should be_nil
          rows.should eq(500_000)
          put.close
        end
      end
    end

    it "ends the upload early when the service has seen enough" do
      with_checked_pool do |pool|
        service = ScriptedFlightService.new
        service.put = ->(reader : Flight::FlightDataReader, results : Flight::PutResultWriter) do
          reader.next_batch.try(&.release)
          results.write("enough".to_slice)
        end
        Support.with_flight(pool, service, initial_window: 65_535_u32) do |client, _|
          batches = Array.new(200) { Support.int_batch(10_000, pool) }
          results = client.do_put(Flight::FlightDescriptor.for_path(["t"]), Arrow::ArrayBatchStream.new(Support::SCHEMA, batches), pool)
          results.map { |result| String.new(result.app_metadata) }.should eq(["enough"])
          # The connection remains usable
          client.do_put(Flight::FlightDescriptor.for_path(["t"]), Arrow::ArrayBatchStream.new(Support::SCHEMA, [Support.int_batch(1, pool)]), pool).size.should eq(1)
        end
      end
    end
  end

  describe "app_metadata" do
    it "travels with DoGet batches and in messages of its own" do
      with_checked_pool do |pool|
        service = ScriptedFlightService.new
        service.get = ->(_ticket : Flight::Ticket) do
          Flight::ArrayChunkStream.new(Support::SCHEMA, [
            Flight::FlightChunk.new(nil, "first".to_slice),
            Flight::FlightChunk.new(Support.int_batch(2, pool), "with".to_slice),
            Flight::FlightChunk.new(Support.int_batch(1, pool)),
            Flight::FlightChunk.new(nil, "last".to_slice),
          ]).as(Arrow::BatchStream)
        end
        Support.with_flight(pool, service) do |client, _|
          stream = client.do_get(Flight::Ticket.new("t"), pool)
          seen = [] of {Int32?, String?}
          while chunk = stream.next_chunk
            seen << {chunk.batch.try(&.row_count), chunk.app_metadata.try { |bytes| String.new(bytes) }}
            chunk.release
          end
          seen.should eq([{nil, "first"}, {2, "with"}, {1, nil}, {nil, "last"}])

          stream = client.do_get(Flight::Ticket.new("t"), pool)
          rows = [] of Int32
          stream.each_batch { |batch| rows << batch.row_count; batch.release }
          rows.should eq([2, 1])
        end
      end
    end
  end

  describe "message sizes" do
    it "splits batches above max_batch_bytes, keeping order and metadata" do
      with_checked_pool do |pool|
        service = ScriptedFlightService.new
        service.exchange = echo_exchange
        Support.with_flight(pool, service, client: {max_batch_bytes: 1000}, max_batch_bytes: nil) do |client, _|
          exchange = client.do_exchange(Flight::FlightDescriptor.for_command("echo"), pool)
          batch = Support.int_batch(1001, pool)
          exchange.write(batch, "end".to_slice)
          exchange.done_writing
          seen = [] of Int64
          sizes = [] of Int32
          tags = [] of Bytes?
          while chunk = exchange.reader.next_chunk
            seen.concat(Support.values(chunk.batch.not_nil!))
            sizes << chunk.batch.not_nil!.row_count
            tags << chunk.app_metadata
            chunk.release
          end
          seen.should eq((0_i64..1000_i64).to_a)
          sizes.max.should be <= 125
          tags.pop.should eq("end".to_slice)
          tags.compact.should be_empty
          exchange.close
          batch.release
        end
      end
    end

    it "splits batches whose rows differ in size, down to single rows" do
      with_checked_pool do |pool|
        service = ScriptedFlightService.new
        schema = Arrow::Schema.new([Arrow::Field.new("s", Arrow::DataType.utf8, nullable: false)])
        text = Array.new(40) { |i| (i % 10 == 0 ? "x" * 5000 : "y") + i.to_s }
        service.get = ->(_ticket : Flight::Ticket) do
          column = Arrow::Utf8ViewArray.from_values(text, pool: pool)
          Arrow::ArrayBatchStream.new(schema, [Arrow::RecordBatch.new(schema, [column] of Arrow::ColumnArray)]).as(Arrow::BatchStream)
        end
        Support.with_flight(pool, service, max_batch_bytes: 2000) do |client, _|
          stream = client.do_get(Flight::Ticket.new("t"), pool)
          seen = [] of String?
          batches = 0
          stream.each_batch do |batch|
            batches += 1
            seen.concat(batch["s"].as(Arrow::Utf8ViewArray).to_a)
            batch.release
          end
          seen.should eq(text)
          batches.should be >= 8
        end
      end
    end

    it "accepts a 100 MB batch by default" do
      with_checked_pool do |pool|
        rows = 13_000_000
        service = ScriptedFlightService.new
        service.put = ->(reader : Flight::FlightDataReader, results : Flight::PutResultWriter) do
          batch = reader.next_batch.not_nil!
          column = batch["v"].as(Arrow::Int64Array)
          results.write("#{batch.row_count} #{column[rows - 1]}".to_slice)
          batch.release
        end
        Support.with_flight(pool, service) do |client, _|
          put = client.start_put(Flight::FlightDescriptor.for_path(["t"]), pool)
          batch = Support.int_batch(rows, pool)
          put.write(batch)
          batch.release
          String.new(put.finish[0].app_metadata).should eq("#{rows} #{rows - 1}")
          put.close
        end
      end
    end

    it "limits messages to what the memory pool permits, and says so" do
      pool = Arrow::MemoryPool.new(limit_bytes: 1_000_000_i64)
      client_pool = Arrow::MemoryPool.new
      server = Flight::FlightServer.new(ScriptedFlightService.new, pool: pool)
      server.max_message_bytes.should eq(1_000_000)
      server.start
      client = Flight::FlightClient.connect("127.0.0.1", server.port)
      begin
        error = expect_raises(Flight::RpcError, /1000000|exceed/) do
          batches = [Support.int_batch(200_000, client_pool)]
          client.do_put(Flight::FlightDescriptor.for_path(["t"]), Arrow::ArrayBatchStream.new(Support::SCHEMA, batches), client_pool)
        end
        error.code.should eq(8)
      ensure
        client.close
        server.stop
      end
      client_pool.used_bytes.should eq(0)
    end

    it "bounds the incomplete messages of a connection" do
      granted = 0_u32
      budget = Flight::H2Grpc::ReceiveBudget.new(1000_u32, 5000_i64, ->(bytes : UInt32) { granted += bytes; nil })
      streams = Array.new(6) { Flight::H2Grpc::InboundStream.new(100_000, 100_000, budget: budget) }
      # A gRPC message header announcing 50,000 bytes, followed by the first 990 of them
      part = Bytes.new(995)
      IO::ByteFormat::BigEndian.encode(50_000_u32, part[1, 4])
      5.times { |i| streams[i].push_data_frame(995_u32, part, false) }
      expect_raises(Flight::H2Grpc::MessageTooLargeError, /max_connection_bytes/) do
        streams[5].push_data_frame(995_u32, part, false)
      end
      streams.each(&.cancel_and_drain)
      budget.buffered_bytes.should eq(0)
    end

    it "withholds the connection window while complete messages pile up" do
      granted = 0_u32
      budget = Flight::H2Grpc::ReceiveBudget.new(1000_u32, 2000_i64, ->(bytes : UInt32) { granted += bytes; nil })
      stream = Flight::H2Grpc::InboundStream.new(100_000, 100_000, budget: budget)
      message = Flight::H2Grpc.encode_grpc_message(Bytes.new(900))
      4.times do
        stream.push_data_frame(message.size.to_u32, message, false)
        budget.on_data_frame(message.size.to_u32)
      end
      # Granted for the first two only
      granted.should eq(2 * message.size)
      4.times { stream.receive?.as(Flight::H2Grpc::PooledMessage).release }
      granted.should eq(4 * message.size)
      budget.buffered_bytes.should eq(0)
      stream.cancel_and_drain
    end
  end

  describe "CallScope" do
    it "cancels whatever waits for the server, from another fiber" do
      with_checked_pool do |pool|
        proceed = Channel(Nil).new
        service = ScriptedFlightService.new
        service.info = ->(_descriptor : Flight::FlightDescriptor) do
          proceed.receive?
          raise ArgumentError.new("too late")
        end
        service.put = ->(_reader : Flight::FlightDataReader, _results : Flight::PutResultWriter) do
          # Never reads, so the client runs out of flow-control window
          proceed.receive?
          nil
        end
        service.get = ->(_ticket : Flight::Ticket) do
          sent = 0
          Support::EndlessStream.new do
            proceed.receive? if (sent += 1) > 3
            Support.int_batch(10, pool)
          end.as(Arrow::BatchStream)
        end
        Support.with_flight(pool, service, client: {initial_window: 65_535_u32}, initial_window: 65_535_u32) do |client, _|
          descriptor = Flight::FlightDescriptor.for_command("x")
          operations = [
            ->(_scope : Flight::CallScope) { client.get_flight_info(descriptor); nil },
            ->(_scope : Flight::CallScope) do
              batches = Array.new(20) { Support.int_batch(100_000, pool) }
              client.do_put(descriptor, Arrow::ArrayBatchStream.new(Support::SCHEMA, batches), pool)
              nil
            end,
            ->(_scope : Flight::CallScope) do
              stream = client.do_get(Flight::Ticket.new("t".to_slice), pool)
              begin
                stream.each_batch(&.release)
              ensure
                stream.close
              end
            end,
          ]
          operations.each do |operation|
            scope = Flight::CallScope.new
            outcome = Channel(Exception?).new(1)
            spawn do
              scope.run { operation.call(scope) }
              outcome.send(nil)
            rescue ex
              outcome.send(ex)
            end
            sleep 50.milliseconds
            scope.cancel("no longer needed")
            select
            when error = outcome.receive
              error.should be_a(Arrow::CancelledError)
              error.not_nil!.message.not_nil!.should contain("no longer needed")
            when timeout(5.seconds)
              fail "still waiting after cancellation"
            end
            expect_raises(Arrow::CancelledError) { scope.run { client.list_flights } }
          end
          # RPCs outside of the scopes are not affected
          client.list_flights.should be_empty
        end
        proceed.close
      end
    end

    it "limits the duration of a block" do
      with_checked_pool do |pool|
        proceed = Channel(Nil).new
        service = ScriptedFlightService.new
        service.info = ->(_descriptor : Flight::FlightDescriptor) do
          proceed.receive?
          raise ArgumentError.new("too late")
        end
        Support.with_flight(pool, service) do |client, _|
          expect_raises(Arrow::TimeoutError, /timed out/) do
            Flight::CallScope.new.run(20.milliseconds) { client.get_flight_info(Flight::FlightDescriptor.for_command("x")) }
          end
          scope = Flight::CallScope.new
          # Long enough for an RPC on a busy machine
          scope.run(500.milliseconds) { client.list_flights }
          sleep 550.milliseconds
          scope.cancelled?.should be_false
          proceed.close
        end
      end
    end

    it "leaves completed RPCs alone" do
      with_checked_pool do |pool|
        service = ScriptedFlightService.new
        service.get = ->(_ticket : Flight::Ticket) { Arrow::SingleBatchStream.new(Support::SCHEMA, Support.int_batch(3, pool)).as(Arrow::BatchStream) }
        Support.with_flight(pool, service) do |client, _|
          scope = Flight::CallScope.new
          stream = scope.run { client.do_get(Flight::Ticket.new("t".to_slice), pool) }
          stream.next_batch.not_nil!.release
          stream.next_batch.should be_nil
          scope.cancel
          stream.next_batch.should be_nil
          stream.close
        end
      end
    end
  end
end
