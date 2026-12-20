require "process"
require "../src/querious-flight"

def assert_true(cond : Bool, msg : String) : Nil
  raise "ASSERTION FAILED: #{msg}" unless cond
end

def assert_eq(actual, expected, msg : String) : Nil
  unless actual == expected
    raise "ASSERTION FAILED: #{msg} (expected #{expected.inspect}, got #{actual.inspect})"
  end
end

def run_cmd(exe : String, args : Array(String)) : {Int32, String, String}
  out_io = IO::Memory.new
  err_io = IO::Memory.new
  status = Process.run(exe, args, output: out_io, error: err_io)
  {status.exit_code, out_io.to_s, err_io.to_s}
end

def ensure_rust_bin(rs_dir : String, bin_name : String) : String
  rs_manifest = File.join(rs_dir, "Cargo.toml")
  rs_src = File.join(rs_dir, "src", "main.rs")
  rs_bin = File.join(rs_dir, "target", "release", bin_name)

  needs_build = !File.exists?(rs_bin)
  unless needs_build
    bin_mtime = File.info(rs_bin).modification_time
    if File.info(rs_manifest).modification_time > bin_mtime || File.info(rs_src).modification_time > bin_mtime
      needs_build = true
    end
  end

  if needs_build
    cargo = Process.find_executable("cargo") || raise "cargo not found in PATH"
    rc, _out, err = run_cmd(cargo, ["build", "--release", "--manifest-path", rs_manifest])
    assert_true(rc == 0, "cargo build failed:\n#{err}")
  end
  assert_true(File.exists?(rs_bin), "Rust binary missing at #{rs_bin}")
  rs_bin
end

SAMPLE_IDS    = [1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64, 7_i64, 8_i64]
SAMPLE_VALS   = [1.5, nil, -3.25, 0.0, 42.125, nil, 99.75, -0.5]
SAMPLE_FLAGS  = [true, false, nil, true, false, true, nil, false]
SAMPLE_LABELS = [
  "",
  "hello",
  nil,
  "outline_string_over_12_bytes",
  "twelve_chars",
  "café 🚀",
  "another_long_outline_payload_99",
  nil,
]

puts "=== querious-flight <-> Rust arrow-flight 58 Bidirectional Validation ==="

rs_dir = File.expand_path("rs", __DIR__)
rs_bin = ensure_rust_bin(rs_dir, "querious_flight_interop")

# ------------------------------------------------------------------
# Direction 1: Rust arrow-flight FlightClient -> Live Crystal FlightServer
# ------------------------------------------------------------------
server_pool = Querious::Columnar::MemoryPool.new
ctx = Fiber::ExecutionContext::Parallel.new("flight-interop-d1", maximum: 2)
session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: server_pool, execution_context: ctx))

sample_schema = Querious::Columnar::Schema.new([
  Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
  Querious::Columnar::Field.new("val", Querious::Columnar::DataType.float64, nullable: true),
  Querious::Columnar::Field.new("flag", Querious::Columnar::DataType.boolean, nullable: true),
  Querious::Columnar::Field.new("label", Querious::Columnar::DataType.utf8_view, nullable: true),
])
sample_batch = Querious::Columnar::RecordBatch.new(sample_schema, [
  Querious::Columnar::Int64Array.from_values(SAMPLE_IDS, pool: server_pool),
  Querious::Columnar::Float64Array.from_nullable(SAMPLE_VALS, pool: server_pool),
  Querious::Columnar::BooleanArray.from_nullable(SAMPLE_FLAGS, pool: server_pool),
  Querious::Columnar::Utf8ViewArray.from_nullable(SAMPLE_LABELS, pool: server_pool),
] of Querious::Columnar::ColumnArray)

n_1k = 1_000
schema_1k = Querious::Columnar::Schema.new([
  Querious::Columnar::Field.new("row_id", Querious::Columnar::DataType.int64, nullable: false),
  Querious::Columnar::Field.new("metric", Querious::Columnar::DataType.float64, nullable: true),
  Querious::Columnar::Field.new("active", Querious::Columnar::DataType.boolean, nullable: true),
  Querious::Columnar::Field.new("tag", Querious::Columnar::DataType.utf8_view, nullable: true),
])
batch_1k = Querious::Columnar::RecordBatch.new(schema_1k, [
  Querious::Columnar::Int64Array.from_values(Array(Int64).new(n_1k, &.to_i64), pool: server_pool),
  Querious::Columnar::Float64Array.from_nullable(
    Array(Float64?).new(n_1k) { |i| i % 10 == 0 ? nil : i.to_f64 * 0.5 },
    pool: server_pool,
  ),
  Querious::Columnar::BooleanArray.from_nullable(
    Array(Bool?).new(n_1k) { |i| i % 7 == 0 ? nil : (i % 2 == 0) },
    pool: server_pool,
  ),
  Querious::Columnar::Utf8ViewArray.from_nullable(
    Array(String?).new(n_1k) do |i|
      if i % 11 == 0
        nil
      elsif i % 2 == 0
        "k_#{i}"
      else
        "long_flight_tag_payload_row_#{i}"
      end
    end,
    pool: server_pool,
  ),
] of Querious::Columnar::ColumnArray)

sample_tbl = session.register_batches("sample", sample_schema, [sample_batch])
tbl_1k = session.register_batches("batch_1k", schema_1k, [batch_1k])

service = Querious::Flight::QueriousFlightService.new(session)
service.register_action("echo") do |body|
  [Querious::Flight::ActionResult.new("echo:#{String.new(body)}".to_slice)]
end

server = Querious::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: server_pool, exec_ctx: ctx)
server.start

begin
  rc, out, err = run_cmd(rs_bin, ["client", server.port.to_s])
  assert_true(rc == 0 && out.includes?("RUST_CLIENT_OK"), "Rust FlightClient failed (exit=#{rc}):\nSTDOUT: #{out}\nSTDERR: #{err}")

  # Verify the table uploaded via Rust DoPut directly on the Crystal server!
  uploaded = session.execute_stream(session.sql("SELECT k, v, ok, note, view_note FROM rust_uploaded ORDER BY k ASC")).collect_batches
  begin
    assert_eq(uploaded.size, 1, "rust_uploaded batch count")
    ub = uploaded[0]
    assert_eq(ub.row_count, 6, "rust_uploaded row_count")
    assert_eq(ub["k"].as(Querious::Columnar::Int64Array).to_a, [10_i64, 20_i64, 30_i64, 40_i64, 50_i64, 60_i64], "rust_uploaded k")
    assert_eq(ub["v"].as(Querious::Columnar::Float64Array).to_a, [1.25, nil, 3.75, 4.5, nil, 10.5], "rust_uploaded v")
    assert_eq(ub["ok"].as(Querious::Columnar::BooleanArray).to_a, [true, false, nil, true, false, true], "rust_uploaded ok")
    assert_eq(
      ub["note"].as(Querious::Columnar::Utf8ViewArray).to_a,
      ["r0", "rust_put_outline_string_1", nil, "r3", "café", "rust_put_outline_string_5"],
      "rust_uploaded note",
    )
    assert_eq(
      ub["view_note"].as(Querious::Columnar::Utf8ViewArray).to_a,
      ["v0", nil, "rust_utf8view_outline_value_2", "v3", "rust_utf8view_outline_value_4", "v5"],
      "rust_uploaded view_note",
    )
  ensure
    uploaded.each(&.release)
  end
ensure
  server.stop
  service.release_ingested
  sample_tbl.release
  tbl_1k.release
end

assert_eq(server_pool.used_bytes, 0_i64, "Direction 1 server_pool used_bytes == 0")
assert_eq(server_pool.live_allocations, 0_i64, "Direction 1 server_pool live_allocations == 0")
puts "  [PASS] Direction 1 (Rust arrow-flight FlightClient -> Crystal FlightServer): list_flights, get_flight_info, get_schema, do_get (sample + 1k rows), do_put (incl. Utf8View), do_action, 0 pool leaks"

# ------------------------------------------------------------------
# Direction 2: Crystal FlightClient -> Live Rust arrow-flight gRPC Server
# ------------------------------------------------------------------
client_pool = Querious::Columnar::MemoryPool.new
rust_proc = Process.new(
  rs_bin,
  ["serve"],
  output: Process::Redirect::Pipe,
  error: Process::Redirect::Pipe,
)

begin
  ready_line = rust_proc.output.gets
  unless ready_line && ready_line.starts_with?("READY ")
    err_text = rust_proc.error.gets_to_end
    raise "Rust server failed to start (got #{ready_line.inspect}): #{err_text}"
  end
  rust_port = ready_line.lchop("READY ").strip.to_i

  client = Querious::Flight::FlightClient.connect("127.0.0.1", rust_port)
  begin
    # 1. list_flights
    r_flights = client.list_flights
    r_paths = r_flights.map(&.descriptor.path).sort!
    assert_eq(r_paths, [["rust_1k"], ["rust_dataset"]], "Rust server list_flights")

    # 2. get_flight_info & get_schema
    ds_info = client.get_flight_info(Querious::Flight::FlightDescriptor.for_path(["rust_dataset"]))
    assert_eq(ds_info.endpoints.size, 1, "rust_dataset endpoints")
    ds_schema = Querious::Flight::WireCodec.decode_schema(ds_info.schema_bytes)
    assert_eq(ds_schema.column_names, ["id", "score", "flag", "name", "view_text"], "rust_dataset schema")

    gs_res = client.get_schema(Querious::Flight::FlightDescriptor.for_path(["rust_dataset"]))
    gs_schema = Querious::Flight::WireCodec.decode_schema(gs_res.schema)
    assert_eq(gs_schema.column_names, ["id", "score", "flag", "name", "view_text"], "rust_dataset get_schema")

    # 3. do_get on rust_dataset (verify every single decoded cell including Rust native Utf8View!)
    ds_batches = client.do_get(ds_info.endpoints[0].ticket, client_pool).collect_batches
    begin
      total_ds_rows = ds_batches.sum(&.row_count)
      assert_eq(total_ds_rows, 8, "rust_dataset total rows")
      row_i = 0
      ds_batches.each do |b|
        ids = b["id"].as(Querious::Columnar::Int64Array)
        scores = b["score"].as(Querious::Columnar::Float64Array)
        flags = b["flag"].as(Querious::Columnar::BooleanArray)
        names = b["name"].as(Querious::Columnar::Utf8ViewArray)
        views = b["view_text"].as(Querious::Columnar::Utf8ViewArray)
        b.row_count.times do |i|
          assert_eq(ids[i], SAMPLE_IDS[row_i], "rust_dataset id[#{row_i}]")
          assert_eq(scores[i], SAMPLE_VALS[row_i], "rust_dataset score[#{row_i}]")
          assert_eq(flags[i], SAMPLE_FLAGS[row_i], "rust_dataset flag[#{row_i}]")
          assert_eq(names[i], SAMPLE_LABELS[row_i], "rust_dataset name[#{row_i}]")
          assert_eq(views[i], SAMPLE_LABELS[row_i], "rust_dataset view_text[#{row_i}]")
          row_i += 1
        end
      end
    ensure
      ds_batches.each(&.release)
    end

    # 4. do_get on rust_1k (multi-batch 1,000-row stream)
    info_r1k = client.get_flight_info(Querious::Flight::FlightDescriptor.for_path(["rust_1k"]))
    r1k_batches = client.do_get(info_r1k.endpoints[0].ticket, client_pool).collect_batches
    begin
      assert_eq(r1k_batches.size, 2, "rust_1k multi-batch count")
      seen = 0
      id_sum = 0_i64
      val_nulls = 0
      flag_nulls = 0
      label_nulls = 0
      r1k_batches.each do |b|
        ids = b["row_id"].as(Querious::Columnar::Int64Array)
        vals = b["val"].as(Querious::Columnar::Float64Array)
        flags = b["flag"].as(Querious::Columnar::BooleanArray)
        labels = b["label"].as(Querious::Columnar::Utf8ViewArray)
        b.row_count.times do |i|
          assert_eq(ids[i], seen.to_i64, "rust_1k row_id[#{seen}]")
          id_sum += ids[i].not_nil!
          if seen % 10 == 0
            assert_true(vals.null?(i), "rust_1k val[#{seen}] null")
            val_nulls += 1
          else
            assert_true((vals[i].not_nil! - seen.to_f64 * 0.25).abs < 1e-12, "rust_1k val[#{seen}]")
          end
          if seen % 7 == 0
            assert_true(flags.null?(i), "rust_1k flag[#{seen}] null")
            flag_nulls += 1
          else
            assert_eq(flags[i], seen % 2 == 0, "rust_1k flag[#{seen}]")
          end
          if seen % 11 == 0
            assert_true(labels.null?(i), "rust_1k label[#{seen}] null")
            label_nulls += 1
          else
            exp = seen % 2 == 0 ? "r_#{seen}" : "rust_server_outline_utf8view_row_#{seen}"
            assert_eq(labels[i], exp, "rust_1k label[#{seen}]")
          end
          seen += 1
        end
      end
      assert_eq(seen, 1_000, "rust_1k total rows")
      assert_eq(id_sum, 499_500_i64, "rust_1k row_id sum")
      assert_eq(val_nulls, 100, "rust_1k val null_count")
      assert_eq(flag_nulls, 143, "rust_1k flag null_count")
      assert_eq(label_nulls, 91, "rust_1k label null_count")
    ensure
      r1k_batches.each(&.release)
    end

    # 5. do_put: upload Crystal RecordBatch -> Rust server verifies every row & sum!
    put_schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("val", Querious::Columnar::DataType.float64, nullable: true),
      Querious::Columnar::Field.new("flag", Querious::Columnar::DataType.boolean, nullable: true),
      Querious::Columnar::Field.new("note", Querious::Columnar::DataType.utf8_view, nullable: true),
    ])
    n_put = 10
    put_batch = Querious::Columnar::RecordBatch.new(put_schema, [
      Querious::Columnar::Int64Array.from_values(Array(Int64).new(n_put) { |i| ((i + 1) * 100).to_i64 }, pool: client_pool),
      Querious::Columnar::Float64Array.from_nullable(
        Array(Float64?).new(n_put) { |i| i % 3 == 0 ? nil : i.to_f64 * 1.5 },
        pool: client_pool,
      ),
      Querious::Columnar::BooleanArray.from_nullable(
        Array(Bool?).new(n_put) { |i| i % 5 == 0 ? nil : (i % 2 == 0) },
        pool: client_pool,
      ),
      Querious::Columnar::Utf8ViewArray.from_nullable(
        Array(String?).new(n_put) do |i|
          if i % 4 == 0
            nil
          elsif i % 2 == 0
            "c_#{i}"
          else
            "crystal_put_outline_payload_#{i}"
          end
        end,
        pool: client_pool,
      ),
    ] of Querious::Columnar::ColumnArray)
    begin
      put_src = Querious::Physical::MemorySourceExec.new(put_schema, [put_batch])
      put_stream = put_src.execute(0, Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: client_pool)))
      put_res = client.do_put(Querious::Flight::FlightDescriptor.for_path(["crystal_upload"]), put_stream, client_pool)
      assert_eq(put_res.size, 1, "Crystal->Rust do_put result count")
      # Expected: rows=10, id_sum=5500, val_sum=(1+2+4+5+7+8)*1.5=40.50, nulls=4(val)+2(flag)+3(note)=9
      assert_eq(
        String.new(put_res[0].app_metadata),
        "verified:rows=10,id_sum=5500,val_sum=40.50,nulls=9",
        "Crystal->Rust do_put verified summary",
      )
    ensure
      put_batch.release
    end

    # 6. do_action
    pong = client.do_action(Querious::Flight::Action.new("ping", "crystal-client".to_slice))
    assert_eq(pong.size, 1, "Rust do_action ping count")
    assert_eq(String.new(pong[0].body), "rust-pong:crystal-client", "Rust do_action ping body")

    stats = client.do_action(Querious::Flight::Action.new("put_stats"))
    assert_eq(stats.size, 1, "Rust do_action put_stats count")
    assert_eq(
      String.new(stats[0].body),
      "verified:rows=10,id_sum=5500,val_sum=40.50,nulls=9",
      "Rust do_action put_stats body",
    )
  ensure
    client.close
  end
ensure
  begin
    rust_proc.signal(Signal::TERM) unless rust_proc.terminated?
  rescue
  end
  begin
    rust_proc.wait unless rust_proc.terminated?
  rescue
  end
end

assert_eq(client_pool.used_bytes, 0_i64, "Direction 2 client_pool used_bytes == 0")
assert_eq(client_pool.live_allocations, 0_i64, "Direction 2 client_pool live_allocations == 0")
puts "  [PASS] Direction 2 (Crystal FlightClient -> Rust arrow-flight server): list_flights, get_flight_info, get_schema, do_get (sample + 1k multi-batch), do_put, do_action, 0 pool leaks"
puts "PASS: querious-flight bidirectional Rust arrow-flight 58 validation succeeded!"
