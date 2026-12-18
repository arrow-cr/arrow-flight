require "json"
require "../src/querious-flight"

module FlightBench
  struct BenchResult
    include JSON::Serializable

    getter name : String
    getter iterations : Int32
    getter min_ms : Float64
    getter median_ms : Float64
    getter p95_ms : Float64
    getter ops_per_sec : Float64
    getter items_per_sec : Float64
    getter unit : String

    def initialize(
      @name : String,
      @iterations : Int32,
      @min_ms : Float64,
      @median_ms : Float64,
      @p95_ms : Float64,
      @ops_per_sec : Float64,
      @items_per_sec : Float64,
      @unit : String,
    )
    end
  end

  struct BenchReport
    include JSON::Serializable

    getter shard : String
    getter benchmarks : Array(BenchResult)

    def initialize(@shard : String, @benchmarks : Array(BenchResult))
    end
  end

  def self.measure(
    name : String,
    items_per_iter : Int64,
    unit : String,
    warmup : Int32 = 2,
    iterations : Int32 = 10,
    &block : -> Nil
  ) : BenchResult
    warmup.times { block.call }

    times = Array(Float64).new(iterations)
    iterations.times do
      t0 = Time.instant
      block.call
      times << (Time.instant - t0).total_milliseconds
    end

    times.sort!
    min_ms = times.first
    mid = times.size // 2
    median_ms = times.size.odd? ? times[mid] : (times[mid - 1] + times[mid]) / 2.0
    p95_idx = ((times.size * 0.95).ceil.to_i - 1).clamp(0, times.size - 1)
    p95_ms = times[p95_idx]

    ops_per_sec = median_ms > 0.0 ? 1000.0 / median_ms : 0.0
    items_per_sec = items_per_iter.to_f64 * ops_per_sec

    BenchResult.new(
      name: name,
      iterations: iterations,
      min_ms: min_ms.round(3),
      median_ms: median_ms.round(3),
      p95_ms: p95_ms.round(3),
      ops_per_sec: ops_per_sec.round(1),
      items_per_sec: items_per_sec.round(1),
      unit: unit,
    )
  end

  def self.print_table(report : BenchReport) : Nil
    puts "Benchmark: #{report.shard}"
    puts "-" * 96
    printf("%-34s %5s %9s %9s %9s %14s %s\n", "Name", "Iters", "Min(ms)", "Med(ms)", "P95(ms)", "Throughput", "Unit")
    puts "-" * 96
    report.benchmarks.each do |b|
      printf(
        "%-34s %5d %9.3f %9.3f %9.3f %14.1f %s\n",
        b.name, b.iterations, b.min_ms, b.median_ms, b.p95_ms, b.items_per_sec, b.unit
      )
    end
    puts "-" * 96
  end

  def self.build_batches(
    schema : Querious::Columnar::Schema,
    pool : Querious::Columnar::MemoryPool,
    num_batches : Int32,
    rows_per_batch : Int32,
  ) : Array(Querious::Columnar::RecordBatch)
    regions = ["us-east", "us-west", "eu-west", "ap-south"]
    Array(Querious::Columnar::RecordBatch).new(num_batches) do |b_idx|
      base = b_idx.to_i64 * rows_per_batch
      ids = Array(Int64).new(rows_per_batch) { |i| base + i }
      regs = Array(String).new(rows_per_batch) { |i| regions[i & 3] }
      amts = Array(Float64).new(rows_per_batch) { |i| ((i % 1000) * 1.25) + 0.5 }
      flags = Array(Bool).new(rows_per_batch) { |i| (i & 1) == 0 }

      Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_values(ids, pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(regs, pool: pool),
        Querious::Columnar::Float64Array.from_values(amts, pool: pool),
        Querious::Columnar::BooleanArray.from_values(flags, pool: pool),
      ] of Querious::Columnar::ColumnArray)
    end
  end

  def self.run : Nil
    json_mode = ARGV.includes?("--json")
    results = [] of BenchResult

    server_pool = Querious::Columnar::MemoryPool.new
    client_pool = Querious::Columnar::MemoryPool.new
    ctx = Fiber::ExecutionContext::Parallel.new("flight-bench", maximum: 2)

    schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
      Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
      Querious::Columnar::Field.new("active", Querious::Columnar::DataType.boolean, nullable: false),
    ])

    session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: server_pool, execution_context: ctx))
    table_batches = build_batches(schema, server_pool, num_batches: 5, rows_per_batch: 10_000)
    tbl = session.register_batches("events", schema, table_batches)

    service = Querious::Flight::QueriousFlightService.new(session)
    server = Querious::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: server_pool, exec_ctx: ctx)
    server.start
    client = Querious::Flight::FlightClient.connect("127.0.0.1", server.port)

    codec_batches = build_batches(schema, client_pool, num_batches: 5, rows_per_batch: 10_000)

    begin
      # 1. Live loopback HTTP/2 Flight DoGet streaming 50k rows via Arrow IPC v5
      ticket = Querious::Flight::Ticket.new("table:events")
      results << measure("flight_doget_50k_rows", 50_000_i64, "rows/s", warmup: 2, iterations: 10) do
        stream = client.do_get(ticket, client_pool)
        total_rows = 0_i64
        begin
          loop do
            msg = stream.next_message
            break if msg.is_a?(Querious::EndOfStream)
            if msg.is_a?(Querious::Columnar::RecordBatch)
              total_rows += msg.row_count
              msg.release
            end
          end
        ensure
          stream.close
        end
        raise "Unexpected row count: #{total_rows}" unless total_rows == 50_000_i64
      end

      # 2. WireCodec encode_flight_batch + decode_flight_batch roundtrip on 50k rows
      results << measure("flight_wire_codec_50k", 50_000_i64, "rows/s", warmup: 2, iterations: 10) do
        total_rows = 0_i64
        codec_batches.each do |batch|
          hdr, body = Querious::Flight::WireCodec.encode_flight_batch(batch, client_pool)
          decoded = Querious::Flight::WireCodec.decode_flight_batch(hdr, body, schema, client_pool)
          total_rows += decoded.row_count
          decoded.release
        end
        raise "Unexpected decoded row count: #{total_rows}" unless total_rows == 50_000_i64
      end
    ensure
      codec_batches.each(&.release)
      client.close
      server.stop
      service.release_ingested
      tbl.release
    end

    report = BenchReport.new("querious-flight", results)
    if json_mode
      puts report.to_json
    else
      print_table(report)
    end
  end
end

FlightBench.run
