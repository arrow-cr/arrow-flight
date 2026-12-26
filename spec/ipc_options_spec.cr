require "./support"
require "./sample_arrays"

private alias Flight = Arrow::Flight
private alias H2 = Arrow::Flight::H2Grpc
private alias IPC = Arrow::IPC
private alias DT = Arrow::DataType

include FlightSpecSupport

private def batch_of(columns : Array(Arrow::ColumnArray)) : Arrow::RecordBatch
  fields = columns.map_with_index { |column, i| Arrow::Field.new("c#{i}", column.data_type) }
  Arrow::RecordBatch.new(Arrow::Schema.new(fields), columns)
end

# A batch with one string column dictionary-encoded as `values` and `keys`.
private def dictionary_batch(values : Array(String), keys : Array(Int32?), pool : Arrow::MemoryPool) : Arrow::RecordBatch
  batch_of([dictionary(values, keys, pool)] of Arrow::ColumnArray)
end

private def dictionary(values : Array(String), keys : Array(Int32?), pool : Arrow::MemoryPool) : Arrow::DictionaryArray
  codes = Arrow::Int32Array.from_values(keys.map { |key| key || 0 }, pool: pool)
  validity = keys.any?(&.nil?) ? Arrow::ValidityBitmap.from_bools(keys.map { |key| !key.nil? }, pool: pool) : nil
  Arrow::DictionaryArray.new(codes, Arrow::Utf8ViewArray.from_values(values, pool: pool), validity)
end

private def strings(batch : Arrow::RecordBatch, column : Int32 = 0) : Array(String?)
  array = batch[column].as(Arrow::DictionaryArray)
  Array.new(array.length) { |i| array.value_string_at?(i) }
end

private def expect_same(got : Arrow::RecordBatch, expected : Arrow::RecordBatch) : Nil
  got.row_count.should eq(expected.row_count)
  got.columns.each_with_index do |column, i|
    fail "column #{i} (#{expected[i].data_type}) arrived as #{column.data_type}" unless column.data_type == expected[i].data_type
    fail "column #{i} (#{column.data_type}) differs" unless column.value_equal?(expected[i])
  end
end

# Service that keeps the uploaded batches and echoes exchanges.
private class Store
  property batches = [] of Arrow::RecordBatch
  getter service = ScriptedFlightService.new
  # Options a handler chooses for its response.
  property options : IPC::WriteOptions?

  def initialize
    @service.put = ->(reader : Flight::FlightDataReader, results : Flight::PutResultWriter) do
      while batch = reader.next_batch
        @batches << batch
      end
      results.write(@batches.size.to_s.to_slice)
    end
    @service.get = ->(_ticket : Flight::Ticket) do
      @options.try { |options| Flight::RequestContext.current.not_nil!.ipc_options = options }
      Arrow::ArrayBatchStream.new(@batches[0].schema, @batches.map(&.retain)).as(Arrow::BatchStream)
    end
    @service.exchange = ->(reader : Flight::FlightDataReader, writer : Flight::FlightDataWriter) do
      @options.try { |options| writer.begin(reader.schema, options) }
      while chunk = reader.next_chunk
        chunk.batch.try { |batch| writer.write(batch, chunk.app_metadata) }
        chunk.release
      end
    end
    @service.info = ->(descriptor : Flight::FlightDescriptor) do
      Flight::FlightInfo.new(Flight::WireCodec.encode_schema(@batches[0].schema), descriptor)
    end
  end

  def release : Nil
    @batches.each(&.release)
    @batches.clear
  end
end

# Sends `batches` through `DoPut`, `DoGet` and `DoExchange` and expects them to arrive intact.
private def round_trip(batches : Array(Arrow::RecordBatch), pool : Arrow::MemoryPool, client : NamedTuple = NamedTuple.new, **options) : Nil
  store = Store.new
  with_flight(pool, store.service, client, **options) do |flight|
    schema = batches[0].schema
    flight.do_put(Flight::FlightDescriptor.for_path(["t"]), Arrow::ArrayBatchStream.new(schema, batches.map(&.retain)))
    store.batches.size.should eq(batches.size)
    store.batches.zip(batches) { |got, expected| expect_same(got, expected) }

    stream = flight.do_get(Flight::Ticket.new("t"), pool)
    stream.schema.fields.should eq(schema.fields)
    batches.each do |expected|
      got = stream.next_batch || fail("DoGet ended early")
      expect_same(got, expected)
      got.release
    end
    stream.next_batch.should be_nil
    stream.close

    exchange = flight.do_exchange(Flight::FlightDescriptor.for_path(["t"]), pool)
    batches.each_with_index do |expected, i|
      exchange.write(expected, "m#{i}".to_slice)
      chunk = exchange.reader.next_chunk || fail("DoExchange ended early")
      chunk.app_metadata.should eq("m#{i}".to_slice)
      expect_same(chunk.batch.not_nil!, expected)
      chunk.release
    end
    exchange.finish
    exchange.close
  end
ensure
  store.try(&.release)
end

# The kinds of the IPC messages sent for `batches`, `{kind, is_delta, body size}`.
private def sent_messages(batches : Array(Arrow::RecordBatch), pool : Arrow::MemoryPool, options : IPC::WriteOptions, max_batch_bytes : Int32? = nil)
  io = IO::Memory.new
  connection = H2::ConnectionWriter.new(io)
  connection.register_stream(1_u32)
  writer = Flight::FlightDataWriter.new(connection, 1_u32, pool, nil, max_batch_bytes, ipc_options: options)
  batches.each { |batch| writer.write(batch) }
  writer.release_buffer
  io.rewind
  data = IO::Memory.new
  while frame = H2.read_frame(io)
    data.write(frame.payload)
  end
  bytes = data.to_slice
  kinds = [] of {UInt8, Bool, Int32}
  until bytes.empty?
    size = IO::ByteFormat::BigEndian.decode(UInt32, bytes[1, 4]).to_i32
    view = Flight::WireCodec.parse_flight_data(bytes[5, size])
    kind = Flight::WireCodec.message_type(view.header)
    kinds << {kind, kind == IPC::MESSAGE_HEADER_DICTIONARY_BATCH && Flight::WireCodec.dictionary_info(view.header)[1], view.body.size}
    bytes = bytes[5 + size..]
  end
  kinds
end

private S = IPC::MESSAGE_HEADER_SCHEMA
private D = IPC::MESSAGE_HEADER_DICTIONARY_BATCH
private R = IPC::MESSAGE_HEADER_RECORD_BATCH

private COMPRESSED = {IPC::Compression::LZ4Frame, IPC::Compression::ZSTD}

private class BoundedStream < Arrow::ArrayBatchStream
  include Flight::CachedFlightSchemaStream

  # Describes the dictionary as a plain column, as a header encoded for other options would.
  def cached_flight_schema_header : Bytes?
    Flight::WireCodec.encode_flight_schema_header(schema)
  end

  def bounded_flight_stream? : Bool
    true
  end
end

describe "Arrow Flight batches" do
  it "carry every Arrow type in every call, compressed or not" do
    with_checked_pool do |pool|
      whole = batch_of(SampleArrays.all(pool))
      batches = [whole, whole.slice(1, 5), whole.slice(2, 1), whole.slice(6, 0)]
      round_trip(batches, pool)
      COMPRESSED.each do |codec|
        options = IPC::WriteOptions.new(compression: codec)
        round_trip(batches, pool, {ipc_options: options}, ipc_options: options)
      end
      batches.each(&.release)
    end
  end

  it "keep dictionaries that are extended, replaced and nested" do
    with_checked_pool do |pool|
      first = [dictionary(%w(a b), [0, 1, nil, 0], pool), nested(%w(x y), pool)] of Arrow::ColumnArray
      extended = [dictionary(%w(a b c), [2, 1, nil, 2], pool), nested(%w(x y z), pool)] of Arrow::ColumnArray
      replaced = [dictionary(%w(q), [0, 0, 0, 0], pool), nested(%w(r), pool)] of Arrow::ColumnArray
      batches = [first, extended, replaced].map { |columns| batch_of(columns) }
      batches << batches[0].retain
      IPC::DictionaryUpdate.each do |update|
        options = IPC::WriteOptions.new(dictionary_update: update)
        round_trip(batches, pool, {ipc_options: options}, ipc_options: options)
      end
      batches.each(&.release)
    end
  end

  it "send a dictionary only when it changes, and as a delta on request" do
    with_checked_pool do |pool|
      a = dictionary_batch(%w(a b), [0, 1], pool)
      b = dictionary_batch(%w(a b c), [2, 1], pool)
      batches = [a, a, b, b]
      sent_messages(batches, pool, IPC::WriteOptions.new).map { |kind, delta, _| {kind, delta} }.should eq(
        [{S, false}, {D, false}, {R, false}, {R, false}, {D, false}, {R, false}, {R, false}])
      sent_messages(batches, pool, IPC::WriteOptions.new(dictionary_update: :delta)).map { |kind, delta, _| {kind, delta} }.should eq(
        [{S, false}, {D, false}, {R, false}, {R, false}, {D, true}, {R, false}, {R, false}])
      sent_messages(batches, pool, IPC::WriteOptions.new(dictionaries: false)).map(&.[0]).should eq([S, R, R, R, R])
      a.release
      b.release
    end
  end

  it "do not repeat a dictionary for the pieces of a large batch" do
    with_checked_pool do |pool|
      batch = dictionary_batch(["a" * 5000, "b"], Array(Int32?).new(4000) { |i| i % 2 }, pool)
      kinds = sent_messages([batch], pool, IPC::WriteOptions.new, max_batch_bytes: 6000)
      kinds.count(&.[0].== D).should eq(1)
      pieces = kinds.select(&.[0].== R)
      pieces.size.should be >= 3
      pieces.each(&.[2].should(be <= 6000))
      batch.release
    end
  end

  it "shrink when their bodies are compressed" do
    with_checked_pool do |pool|
      batch = int_batch(5000, pool)
      COMPRESSED.each do |codec|
        sent_messages([batch], pool, IPC::WriteOptions.new(compression: codec)).last[2].should be < 35_000
      end
      batch.release
    end
  end

  it "follow the options a handler chooses" do
    with_checked_pool do |pool|
      store = Store.new
      with_flight(pool, store.service) do |client|
        path = Flight::FlightDescriptor.for_path(["t"])
        batch = dictionary_batch(%w(a b), [1, 0], pool)
        client.do_put(path, Arrow::ArrayBatchStream.new(batch.schema, [batch.retain]))
        store.options = IPC::WriteOptions.new(dictionaries: false)

        stream = client.do_get(Flight::Ticket.new("t"), pool)
        stream.schema[0].data_type.should eq(DT.utf8_view)
        stream.next_batch.not_nil!.tap(&.[0].as(Arrow::Utf8ViewArray).to_a.should(eq(%w(b a)))).release
        stream.close

        exchange = client.do_exchange(path, pool)
        exchange.write(batch)
        exchange.reader.schema[0].data_type.should eq(DT.utf8_view)
        exchange.finish
        exchange.close
        batch.release
      end
      store.release
    end
  end

  it "are described the same by FlightInfo and the stream" do
    with_checked_pool do |pool|
      {true, false}.each do |keep|
        store = Store.new
        store.batches << dictionary_batch(%w(a b), [1, 0], pool)
        with_flight(pool, store.service, ipc_options: IPC::WriteOptions.new(dictionaries: keep)) do |client|
          info = client.get_flight_info(Flight::FlightDescriptor.for_path(["t"]))
          described = Flight::WireCodec.decode_schema(info.schema_bytes)
          described[0].data_type.dictionary?.should eq(keep)
          stream = client.do_get(Flight::Ticket.new("t"), pool)
          stream.schema.fields.should eq(described.fields)
          stream.each_batch(&.release)
        end
        store.release
      end
    end
  end

  it "keep dictionaries in bounded streams, however large" do
    with_checked_pool do |pool|
      small = dictionary_batch(%w(a b), [1, 0], pool)
      large = dictionary_batch(%w(a c), Array(Int32?).new(400_000) { |i| i % 2 }, pool)
      service = ScriptedFlightService.new
      with_flight(pool, service, max_batch_bytes: 1_000_000) do |client|
        [[small], [small, large, small], [large]].each do |batches|
          service.get = ->(_ticket : Flight::Ticket) do
            BoundedStream.new(batches[0].schema, batches.map(&.retain)).as(Arrow::BatchStream)
          end
          stream = client.do_get(Flight::Ticket.new("t"), pool)
          got = [] of String?
          while batch = stream.next_batch
            got.concat(strings(batch))
            batch.release
          end
          stream.close
          got.should eq(batches.flat_map { |b| strings(b) })
        end
      end
      small.release
      large.release
    end
  end

  it "are received with large offsets even if the schema is already known" do
    with_checked_pool do |pool|
      # What a server may send for a plain string column: `large_utf8` instead of `utf8`.
      known = Arrow::Schema.new([Arrow::Field.new("c0", DT.utf8_view)])
      plain = batch_of([Arrow::Utf8ViewArray.from_values(%w(a b), pool: pool)] of Arrow::ColumnArray)
      service = ScriptedFlightService.new
      service.get = ->(_ticket : Flight::Ticket) { Arrow::ArrayBatchStream.new(plain.schema, [plain.retain]).as(Arrow::BatchStream) }
      with_flight(pool, service) do |client|
        stream = client.do_get(Flight::Ticket.new("t"), pool, known_schema: known)
        stream.schema.should be(known)
        stream.each_batch(&.release)
      end
      plain.release
    end
  end
end

# `list<dictionary>` and `struct<dictionary>` columns of four rows.
private def nested(values : Array(String), pool : Arrow::MemoryPool) : Arrow::ColumnArray
  keys = Array(Int32?).new(8) { |i| i % values.size }
  offsets = Arrow::Int32Array.from_values([0, 3, 3, 5, 8], pool: pool)
  list = Arrow::ListArray.new(offsets.values.retain, dictionary(values, keys, pool), 4)
  offsets.release
  Arrow::StructArray.new(["d", "l"], [dictionary(values, keys[0, 4], pool), list] of Arrow::ColumnArray, 4)
end
