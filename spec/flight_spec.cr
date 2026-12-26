require "./spec_helper"
require "file_utils"

# Lightweight in-memory FlightService for standalone Arrow Flight specs.
private class TestFlightService
  include Arrow::Flight::FlightService

  getter location_uri : String

  @mutex = Sync::RWLock.new
  @tables = {} of String => {Arrow::Schema, Array(Arrow::RecordBatch)}
  @actions = {} of String => Proc(Bytes, Array(Arrow::Flight::ActionResult))

  def initialize(@location_uri : String = "grpc://127.0.0.1:8815")
  end

  def register_table(name : String, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Nil
    @mutex.write do
      if old = @tables[name]?
        old[1].each(&.release)
      end
      @tables[name] = {schema, batches.map(&.retain)}
    end
  end

  def register_action(type : String, &block : Bytes -> Array(Arrow::Flight::ActionResult)) : Nil
    @mutex.write { @actions[type] = block }
  end

  def get_flight_info(descriptor : Arrow::Flight::FlightDescriptor) : Arrow::Flight::FlightInfo
    tname = case descriptor.type
            when .path? then descriptor.path.join(".")
            when .cmd?  then String.new(descriptor.cmd)
            else             raise Arrow::Error.new("FlightDescriptor must specify CMD or PATH")
            end

    entry = @mutex.read { @tables[tname]? }
    raise Arrow::SchemaError.new("Table #{tname.inspect} not found") unless entry
    schema, batches = entry
    total_rows = batches.sum(&.row_count).to_i64
    ep = Arrow::Flight::FlightEndpoint.new(
      Arrow::Flight::Ticket.new("table:#{tname}"),
      [Arrow::Flight::Location.new(@location_uri)],
    )
    Arrow::Flight::FlightInfo.new(
      Arrow::Flight::WireCodec.encode_schema(schema),
      descriptor,
      [ep],
      total_records: total_rows,
    )
  end

  def list_flights(criteria : Arrow::Flight::Criteria) : Array(Arrow::Flight::FlightInfo)
    names = @mutex.read { @tables.keys.sort! }
    names.map { |name| get_flight_info(Arrow::Flight::FlightDescriptor.for_path([name])) }
  end

  def do_get(ticket : Arrow::Flight::Ticket) : Arrow::BatchStream
    raw = String.new(ticket.ticket)
    tname = raw.starts_with?("table:") ? raw.lchop("table:") : raw
    entry = @mutex.read { @tables[tname]? }
    raise Arrow::SchemaError.new("Table #{tname.inspect} not found") unless entry
    schema, batches = entry
    Arrow::ArrayBatchStream.from_retained(schema, batches)
  end

  def do_put(
    descriptor : Arrow::Flight::FlightDescriptor,
    schema : Arrow::Schema,
    batches : Array(Arrow::RecordBatch),
  ) : Arrow::Flight::PutResult
    tname = descriptor.path.empty? ? "flight_put" : descriptor.path.join(".")
    total_rows = batches.sum(&.row_count).to_i64
    @mutex.write do
      if old = @tables[tname]?
        old[1].each(&.release)
      end
      @tables[tname] = {schema, batches}
    end
    Arrow::Flight::PutResult.new("rows=#{total_rows}".to_slice)
  end

  def do_action(action : Arrow::Flight::Action) : Array(Arrow::Flight::ActionResult)
    if custom = @mutex.read { @actions[action.type]? }
      return custom.call(action.body)
    end

    case action.type
    when "health"
      [Arrow::Flight::ActionResult.new("ok".to_slice)]
    when "list_tables"
      @mutex.read { @tables.keys.sort! }.map { |n| Arrow::Flight::ActionResult.new(n.to_slice) }
    else
      raise Arrow::UnsupportedError.new("Unknown Flight action: #{action.type.inspect}")
    end
  end

  def release : Nil
    @mutex.write do
      @tables.each_value { |(_, bs)| bs.each(&.release) }
      @tables.clear
    end
  end
end

describe "Arrow Flight HTTP/2 gRPC Server & Client" do
  it "executes ListFlights, GetSchema, GetFlightInfo, DoGet, DoPut, and DoAction over live TCP HTTP/2 gRPC" do
    with_checked_pool do |server_pool|
      with_checked_pool do |client_pool|
        ctx = Fiber::ExecutionContext::Parallel.new("flight-spec", maximum: 2)

        schema = Arrow::Schema.new([
          Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
        ])
        b1 = Arrow::RecordBatch.new(schema, [
          Arrow::Utf8ViewArray.from_values(["east", "west", "east"], pool: server_pool),
          Arrow::Float64Array.from_values([10.0, 50.0, 30.0], pool: server_pool),
        ] of Arrow::ColumnArray)

        service = TestFlightService.new
        service.register_table("sales", schema, [b1])
        b1.release
        service.register_action("ping") { |body| [Arrow::Flight::ActionResult.new("pong:#{String.new(body)}".to_slice)] }

        server = Arrow::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: server_pool, exec_ctx: ctx)
        server.start

        client = Arrow::Flight::FlightClient.connect("127.0.0.1", server.port)
        begin
          # 1. ListFlights & GetSchema
          flights = client.list_flights
          flights.size.should eq(1)
          flights[0].descriptor.path.should eq(["sales"])

          schema_res = client.get_schema(Arrow::Flight::FlightDescriptor.for_path(["sales"]))
          Arrow::Flight::WireCodec.decode_schema(schema_res.schema).column_names.should eq(["region", "amount"])

          # 2. GetFlightInfo + DoGet (and do_get_stream alias)
          info = client.get_flight_info(Arrow::Flight::FlightDescriptor.for_command("sales"))
          info.endpoints.size.should eq(1)
          info.total_records.should eq(3_i64)
          out_schema = Arrow::Flight::WireCodec.decode_schema(info.schema_bytes)
          out_schema.column_names.should eq(["region", "amount"])

          stream = client.do_get_stream(info.endpoints[0].ticket, client_pool)
          batches = stream.collect_batches
          batches.size.should eq(1)
          batches[0]["region"].as(Arrow::Utf8ViewArray).to_a.should eq(["east", "west", "east"])
          batches[0]["amount"].as(Arrow::Float64Array).to_a.should eq([10.0, 50.0, 30.0])
          batches.each(&.release)

          # 3. DoPut: upload new columnar batches from client -> server table "ingested"
          put_batch = Arrow::RecordBatch.new(schema, [
            Arrow::Utf8ViewArray.from_values(["north", "south"], pool: client_pool),
            Arrow::Float64Array.from_values([100.0, 200.0], pool: client_pool),
          ] of Arrow::ColumnArray)
          put_stream = Arrow::SingleBatchStream.new(schema, put_batch)

          put_results = client.do_put(Arrow::Flight::FlightDescriptor.for_path(["ingested"]), put_stream, client_pool)
          put_results.size.should eq(1)
          String.new(put_results[0].app_metadata).should eq("rows=2")

          # Immediately read the newly ingested table via DoGet!
          ingested_info = client.get_flight_info(Arrow::Flight::FlightDescriptor.for_path(["ingested"]))
          ingested_batches = client.do_get(ingested_info.endpoints[0].ticket, client_pool).collect_batches
          ingested_batches[0]["region"].as(Arrow::Utf8ViewArray).to_a.should eq(["north", "south"])
          ingested_batches[0]["amount"].as(Arrow::Float64Array).to_a.should eq([100.0, 200.0])
          ingested_batches.each(&.release)

          # 4. DoAction (built-in + custom)
          health = client.do_action(Arrow::Flight::Action.new("health"))
          String.new(health[0].body).should eq("ok")

          pong = client.do_action(Arrow::Flight::Action.new("ping", "hello".to_slice))
          String.new(pong[0].body).should eq("pong:hello")

          # 5. Error propagation over gRPC trailers
          expect_raises(Arrow::Error, /grpc-status=13/) do
            client.get_flight_info(Arrow::Flight::FlightDescriptor.for_path(["nonexistent_table"]))
          end
        ensure
          client.close
          server.stop
          service.release
        end
      end
    end
  end

  describe "RFC 7541 HPACK Huffman, Static/Dynamic Table, & HTTP/2 Framing" do
    it "decodes RFC 7541 Huffman test vectors and gRPC paths" do
      huff = Arrow::Flight::H2Grpc::Hpack::Huffman

      huff.decode("f1e3c2e5f23a6ba0ab90f4ff".hexbytes).should eq("www.example.com")
      huff.decode("a8eb10649cbf".hexbytes).should eq("no-cache")
      huff.decode("25a849e95ba97d7f".hexbytes).should eq("custom-key")
      huff.decode("25a849e95bb8e8b4bf".hexbytes).should eq("custom-value")
      huff.decode("1d75d0620d263d4c4d6564".hexbytes).should eq("application/grpc")
      huff.decode("6076587f0bcb41a69d2bd761d2721e85f0d069a74ee2d9dcc42b188a9c341a69d392a94f".hexbytes).should eq(
        "/arrow.flight.protocol.FlightService/GetFlightInfo"
      )

      ["application/grpc", "/arrow.flight.protocol.FlightService/Handshake", "tonic/0.12.3", ""].each do |sample|
        huff.decode(huff.encode(sample)).should eq(sample)
      end

      expect_raises(Arrow::Error, /Huffman/) do
        huff.decode(Bytes[0xf1_u8, 0xe3_u8, 0xc2_u8, 0xe5_u8, 0xf2_u8, 0x3a_u8, 0x6b_u8, 0xa0_u8, 0xab_u8, 0x90_u8, 0xf4_u8, 0xfe_u8])
      end
    end

    it "supports complete 61-entry RFC 7541 static table and dynamic table insertion, lookup, and eviction" do
      Arrow::Flight::H2Grpc::Hpack::STATIC_TABLE.size.should eq(61)
      Arrow::Flight::H2Grpc::Hpack::STATIC_TABLE[1].should eq({":authority", ""})
      Arrow::Flight::H2Grpc::Hpack::STATIC_TABLE[16].should eq({"accept-encoding", "gzip, deflate"})
      Arrow::Flight::H2Grpc::Hpack::STATIC_TABLE[61].should eq({"www-authenticate", ""})

      decoder = Arrow::Flight::H2Grpc::Hpack::Decoder.new(max_table_size: 256)

      req1_block = "828684418cf1e3c2e5f23a6ba0ab90f4ff".hexbytes
      h1 = decoder.decode(req1_block)
      h1.should eq({
        ":method"    => "GET",
        ":scheme"    => "http",
        ":path"      => "/",
        ":authority" => "www.example.com",
      })
      decoder.dynamic_table.size.should eq(1)
      decoder.current_size.should eq(":authority".bytesize + "www.example.com".bytesize + 32)

      req2_block = "828684be5886a8eb10649cbf".hexbytes
      h2 = decoder.decode(req2_block)
      h2.should eq({
        ":method"       => "GET",
        ":scheme"       => "http",
        ":path"         => "/",
        ":authority"    => "www.example.com",
        "cache-control" => "no-cache",
      })
      decoder.dynamic_table.size.should eq(2)
      decoder.lookup(62).should eq({"cache-control", "no-cache"})
      decoder.lookup(63).should eq({":authority", "www.example.com"})

      size_update = IO::Memory.new
      size_update.write_byte(0x20_u8 | 31_u8)
      size_update.write_byte((60 - 31).to_u8)
      decoder.decode(size_update.to_slice)
      decoder.max_table_size.should eq(60)
      decoder.dynamic_table.size.should eq(1)
      decoder.lookup(62).should eq({"cache-control", "no-cache"})
      decoder.lookup(63).should be_nil

      decoder.insert("x-id", "1234")
      decoder.dynamic_table.size.should eq(1)
      decoder.lookup(62).should eq({"x-id", "1234"})

      decoder.insert("x-huge", "a" * 50)
      decoder.dynamic_table.should be_empty
      decoder.current_size.should eq(0)
    end

    it "strips PADDED and PRIORITY fields from HEADERS and DATA frames" do
      plain = Arrow::Flight::H2Grpc::Frame.new(
        Arrow::Flight::H2Grpc::FRAME_HEADERS,
        Arrow::Flight::H2Grpc::FLAG_END_HEADERS,
        1_u32,
        Bytes[0x83_u8, 0x86_u8]
      )
      Arrow::Flight::H2Grpc.strip_headers_payload(plain).should eq(Bytes[0x83_u8, 0x86_u8])

      padded_hdr = Arrow::Flight::H2Grpc::Frame.new(
        Arrow::Flight::H2Grpc::FRAME_HEADERS,
        Arrow::Flight::H2Grpc::FLAG_END_HEADERS | Arrow::Flight::H2Grpc::FLAG_PADDED,
        1_u32,
        Bytes[3_u8, 0x83_u8, 0x86_u8, 0_u8, 0_u8, 0_u8]
      )
      Arrow::Flight::H2Grpc.strip_headers_payload(padded_hdr).should eq(Bytes[0x83_u8, 0x86_u8])

      prio_hdr = Arrow::Flight::H2Grpc::Frame.new(
        Arrow::Flight::H2Grpc::FRAME_HEADERS,
        Arrow::Flight::H2Grpc::FLAG_END_HEADERS | Arrow::Flight::H2Grpc::FLAG_PRIORITY,
        1_u32,
        Bytes[0x80_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x10_u8, 0x83_u8, 0x86_u8]
      )
      Arrow::Flight::H2Grpc.strip_headers_payload(prio_hdr).should eq(Bytes[0x83_u8, 0x86_u8])

      both_hdr = Arrow::Flight::H2Grpc::Frame.new(
        Arrow::Flight::H2Grpc::FRAME_HEADERS,
        Arrow::Flight::H2Grpc::FLAG_END_HEADERS | Arrow::Flight::H2Grpc::FLAG_PADDED | Arrow::Flight::H2Grpc::FLAG_PRIORITY,
        1_u32,
        Bytes[2_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x01_u8, 0xff_u8, 0x83_u8, 0x86_u8, 0x00_u8, 0x00_u8]
      )
      Arrow::Flight::H2Grpc.strip_headers_payload(both_hdr).should eq(Bytes[0x83_u8, 0x86_u8])

      padded_data = Arrow::Flight::H2Grpc::Frame.new(
        Arrow::Flight::H2Grpc::FRAME_DATA,
        Arrow::Flight::H2Grpc::FLAG_PADDED,
        1_u32,
        Bytes[4_u8, 'h'.ord.to_u8, 'i'.ord.to_u8, 0_u8, 0_u8, 0_u8, 0_u8]
      )
      Arrow::Flight::H2Grpc.strip_data_payload(padded_data).should eq("hi".to_slice)
    end

    it "decompresses gzip-encoded gRPC messages in GrpcMessageDecoder when enabled" do
      raw_payload = "hello compressed arrow flight payload".to_slice
      gz_io = IO::Memory.new
      Compress::Gzip::Writer.open(gz_io) { |gz| gz.write(raw_payload) }
      gz_bytes = gz_io.to_slice

      framed = Bytes.new(5 + gz_bytes.size)
      framed[0] = 1_u8
      IO::ByteFormat::BigEndian.encode(gz_bytes.size.to_u32, framed[1, 4])
      gz_bytes.copy_to(framed + 5)

      dec = Arrow::Flight::H2Grpc::GrpcMessageDecoder.new(gzip: true)
      dec.push(framed)
      msgs = [] of Bytes
      dec.each_message { |m| msgs << m }
      msgs.size.should eq(1)
      msgs[0].should eq(raw_payload)

      dec_plain = Arrow::Flight::H2Grpc::GrpcMessageDecoder.new(gzip: false)
      dec_plain.push(framed)
      expect_raises(Arrow::UnsupportedError, /gzip/) do
        dec_plain.each_message { |_m| }
      end
    end

    it "handles tonic/h2-style PRIORITY, PADDED, CONTINUATION, Huffman, dynamic table, and Handshake over live TCP" do
      with_checked_pool do |pool|
        ctx = Fiber::ExecutionContext::Parallel.new("flight-h2-interop", maximum: 2)
        service = TestFlightService.new
        server = Arrow::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: pool, exec_ctx: ctx)
        server.start

        socket = TCPSocket.new("127.0.0.1", server.port)
        begin
          client_hpack = Arrow::Flight::H2Grpc::Hpack::Decoder.new

          socket.write(Arrow::Flight::H2Grpc::PREFACE)
          Arrow::Flight::H2Grpc.write_settings(socket)

          Arrow::Flight::H2Grpc.write_frame(
            socket,
            Arrow::Flight::H2Grpc::FRAME_PRIORITY,
            0_u8,
            1_u32,
            Bytes[0_u8, 0_u8, 0_u8, 0_u8, 16_u8]
          )

          hs_path_huff = Arrow::Flight::H2Grpc::Hpack::Huffman.encode(Arrow::Flight::PATH_HANDSHAKE)
          block1 = IO::Memory.new
          block1.write_byte(0x83_u8)
          block1.write_byte(0x86_u8)
          block1.write_byte(0x44_u8)
          block1.write_byte(0x80_u8 | hs_path_huff.size.to_u8)
          block1.write(hs_path_huff)
          b1_bytes = block1.to_slice
          split = b1_bytes.size // 2

          hdr1_payload = IO::Memory.new
          hdr1_payload.write_byte(2_u8)
          hdr1_payload.write(Bytes[0_u8, 0_u8, 0_u8, 0_u8, 0x10_u8])
          hdr1_payload.write(b1_bytes[0, split])
          hdr1_payload.write(Bytes[0_u8, 0_u8])
          Arrow::Flight::H2Grpc.write_frame(
            socket,
            Arrow::Flight::H2Grpc::FRAME_HEADERS,
            Arrow::Flight::H2Grpc::FLAG_PADDED | Arrow::Flight::H2Grpc::FLAG_PRIORITY | Arrow::Flight::H2Grpc::FLAG_END_STREAM,
            1_u32,
            hdr1_payload.to_slice
          )
          Arrow::Flight::H2Grpc.write_frame(
            socket,
            Arrow::Flight::H2Grpc::FRAME_CONTINUATION,
            Arrow::Flight::H2Grpc::FLAG_END_HEADERS,
            1_u32,
            b1_bytes[split..]
          )

          s1_status = ""
          s1_data_bytes = 0
          loop do
            frame = Arrow::Flight::H2Grpc.read_frame(socket).not_nil!
            case frame.type
            when Arrow::Flight::H2Grpc::FRAME_SETTINGS
              Arrow::Flight::H2Grpc.write_settings_ack(socket) unless frame.ack?
            when Arrow::Flight::H2Grpc::FRAME_HEADERS
              next unless frame.stream_id == 1_u32
              hdrs = client_hpack.decode(Arrow::Flight::H2Grpc.strip_headers_payload(frame))
              if st = hdrs["grpc-status"]?
                s1_status = st
              end
              break if frame.end_stream?
            when Arrow::Flight::H2Grpc::FRAME_DATA
              s1_data_bytes += frame.payload.size if frame.stream_id == 1_u32
              break if frame.stream_id == 1_u32 && frame.end_stream?
            end
          end
          s1_status.should eq("0")
          s1_data_bytes.should eq(0)

          action_path_huff = Arrow::Flight::H2Grpc::Hpack::Huffman.encode(Arrow::Flight::PATH_DO_ACTION)
          block3 = IO::Memory.new
          block3.write_byte(0x83_u8)
          block3.write_byte(0x86_u8)
          block3.write_byte(0x44_u8)
          block3.write_byte(0x80_u8 | action_path_huff.size.to_u8)
          block3.write(action_path_huff)
          block3.write_byte(0x00_u8)
          enc_name = "grpc-encoding".to_slice
          block3.write_byte(enc_name.size.to_u8)
          block3.write(enc_name)
          enc_val = Arrow::Flight::H2Grpc::Hpack::Huffman.encode("gzip")
          block3.write_byte(0x80_u8 | enc_val.size.to_u8)
          block3.write(enc_val)
          Arrow::Flight::H2Grpc.write_frame(
            socket,
            Arrow::Flight::H2Grpc::FRAME_HEADERS,
            Arrow::Flight::H2Grpc::FLAG_END_HEADERS,
            3_u32,
            block3.to_slice
          )

          action_proto = Arrow::Flight::Action.new("health").to_proto
          gz_io = IO::Memory.new
          Compress::Gzip::Writer.open(gz_io) { |gz| gz.write(action_proto) }
          gz_body = gz_io.to_slice

          data_payload = IO::Memory.new
          data_payload.write_byte(3_u8)
          data_payload.write_byte(1_u8)
          data_payload.write_bytes(gz_body.size.to_u32, IO::ByteFormat::BigEndian)
          data_payload.write(gz_body)
          data_payload.write(Bytes[0_u8, 0_u8, 0_u8])
          Arrow::Flight::H2Grpc.write_frame(
            socket,
            Arrow::Flight::H2Grpc::FRAME_DATA,
            Arrow::Flight::H2Grpc::FLAG_PADDED | Arrow::Flight::H2Grpc::FLAG_END_STREAM,
            3_u32,
            data_payload.to_slice
          )

          dec3 = Arrow::Flight::H2Grpc::GrpcMessageDecoder.new
          s3_msgs = [] of Bytes
          s3_status = ""
          loop do
            frame = Arrow::Flight::H2Grpc.read_frame(socket).not_nil!
            case frame.type
            when Arrow::Flight::H2Grpc::FRAME_HEADERS
              next unless frame.stream_id == 3_u32
              hdrs = client_hpack.decode(Arrow::Flight::H2Grpc.strip_headers_payload(frame))
              if st = hdrs["grpc-status"]?
                s3_status = st
              end
              break if frame.end_stream?
            when Arrow::Flight::H2Grpc::FRAME_DATA
              next unless frame.stream_id == 3_u32
              dec3.push(Arrow::Flight::H2Grpc.strip_data_payload(frame))
              dec3.each_message { |m| s3_msgs << m }
              break if frame.end_stream?
            end
          end
          s3_status.should eq("0")
          s3_msgs.size.should eq(1)
          String.new(Arrow::Flight::ActionResult.from_proto(s3_msgs[0]).body).should eq("ok")

          # Stream 5: Reuse dynamic table index 62
          block5 = IO::Memory.new
          block5.write_byte(0x83_u8)
          block5.write_byte(0x86_u8)
          block5.write_byte(0x80_u8 | 62_u8)
          Arrow::Flight::H2Grpc.write_frame(
            socket,
            Arrow::Flight::H2Grpc::FRAME_HEADERS,
            Arrow::Flight::H2Grpc::FLAG_END_HEADERS,
            5_u32,
            block5.to_slice
          )
          Arrow::Flight::H2Grpc.write_grpc_message(socket, 5_u32, action_proto, end_stream: true)

          dec5 = Arrow::Flight::H2Grpc::GrpcMessageDecoder.new
          s5_msgs = [] of Bytes
          s5_status = ""
          loop do
            frame = Arrow::Flight::H2Grpc.read_frame(socket).not_nil!
            case frame.type
            when Arrow::Flight::H2Grpc::FRAME_HEADERS
              next unless frame.stream_id == 5_u32
              hdrs = client_hpack.decode(Arrow::Flight::H2Grpc.strip_headers_payload(frame))
              if st = hdrs["grpc-status"]?
                s5_status = st
              end
              break if frame.end_stream?
            when Arrow::Flight::H2Grpc::FRAME_DATA
              next unless frame.stream_id == 5_u32
              dec5.push(Arrow::Flight::H2Grpc.strip_data_payload(frame))
              dec5.each_message { |m| s5_msgs << m }
              break if frame.end_stream?
            end
          end
          s5_status.should eq("0")
          s5_msgs.size.should eq(1)
          String.new(Arrow::Flight::ActionResult.from_proto(s5_msgs[0]).body).should eq("ok")
        ensure
          socket.close rescue nil
          server.stop
          service.release
        end
      end
    end
  end

  describe "Production Hardening, Flow Control, Zstd, TLS/mTLS, Multiplexing, Pooling, & Auth" do
    it "prevents UInt32->Int32 negative length overflow and enforces max_message_bytes and max_decompressed_bytes for gzip & zstd" do
      malicious = Bytes[0_u8, 0x80_u8, 0x00_u8, 0x00_u8, 0x01_u8, 0xAA_u8]
      dec = Arrow::Flight::H2Grpc::GrpcMessageDecoder.new(max_message_bytes: 1024)
      dec.push(malicious)
      expect_raises(Arrow::Error, /max_message_bytes/) do
        dec.each_message { |_| }
      end

      big_payload = ("A" * 16_384).to_slice
      zstd_bytes = Arrow::Flight::H2Grpc::Zstd.compress(big_payload)
      zstd_bytes.size.should be < 512

      framed_zstd = Arrow::Flight::H2Grpc.encode_grpc_message(big_payload, compression: "zstd")
      zdec = Arrow::Flight::H2Grpc::GrpcMessageDecoder.new(encoding: "zstd", max_decompressed_bytes: 32_768)
      zdec.push(framed_zstd)
      out = [] of Bytes
      zdec.each_message { |m| out << m }
      out.size.should eq(1)
      out[0].should eq(big_payload)

      zdec_small = Arrow::Flight::H2Grpc::GrpcMessageDecoder.new(encoding: "zstd", max_decompressed_bytes: 1024)
      zdec_small.push(framed_zstd)
      expect_raises(Arrow::Error, /max_decompressed_bytes/) do
        zdec_small.each_message { |_| }
      end

      framed_gzip = Arrow::Flight::H2Grpc.encode_grpc_message(big_payload, compression: "gzip")
      gdec_small = Arrow::Flight::H2Grpc::GrpcMessageDecoder.new(gzip: true, max_decompressed_bytes: 1024)
      gdec_small.push(framed_gzip)
      expect_raises(Arrow::Error, /max_decompressed_bytes/) do
        gdec_small.each_message { |_| }
      end

      oversized_hdr = Bytes[0x01_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x01_u8]
      expect_raises(Arrow::Flight::H2Grpc::FrameSizeError) do
        Arrow::Flight::H2Grpc.read_frame(IO::Memory.new(oversized_hdr), max_frame_size: 16_384)
      end
    end

    it "enforces RFC 7540 connection & per-stream send windows, sends initial conn WINDOW_UPDATE, and honors SETTINGS_MAX_CONCURRENT_STREAMS" do
      with_checked_pool do |pool|
        ctx = Fiber::ExecutionContext::Parallel.new("flight-fc-spec", maximum: 2)
        service = TestFlightService.new
        payload_str = "x" * 4096
        service.register_action("big") { |_| [Arrow::Flight::ActionResult.new(payload_str.to_slice)] }

        server = Arrow::Flight::FlightServer.new(
          service,
          host: "127.0.0.1",
          port: 0,
          pool: pool,
          exec_ctx: ctx,
          max_concurrent_streams: 1_u32,
        )
        server.start

        socket = TCPSocket.new("127.0.0.1", server.port)
        begin
          socket.write(Arrow::Flight::H2Grpc::PREFACE)
          Arrow::Flight::H2Grpc.write_settings(socket, initial_window: 512_u32, max_frame_size: 16_384_u32)

          saw_settings = false
          saw_conn_wu = false
          2.times do
            f = Arrow::Flight::H2Grpc.read_frame(socket).not_nil!
            if f.type == Arrow::Flight::H2Grpc::FRAME_SETTINGS && !f.ack?
              saw_settings = true
              Arrow::Flight::H2Grpc.write_settings_ack(socket)
            elsif f.type == Arrow::Flight::H2Grpc::FRAME_WINDOW_UPDATE && f.stream_id == 0_u32
              saw_conn_wu = true
              Arrow::Flight::H2Grpc.parse_window_update(f.payload).should be > 65_535_u32
            end
          end
          saw_settings.should be_true
          saw_conn_wu.should be_true

          hdrs = Arrow::Flight::H2Grpc::Hpack.encode_headers([
            {":method", "POST"},
            {":scheme", "http"},
            {":path", Arrow::Flight::PATH_DO_ACTION},
            {"content-type", "application/grpc"},
          ])
          Arrow::Flight::H2Grpc.write_frame(socket, Arrow::Flight::H2Grpc::FRAME_HEADERS, Arrow::Flight::H2Grpc::FLAG_END_HEADERS, 1_u32, hdrs)
          Arrow::Flight::H2Grpc.write_grpc_message(socket, 1_u32, Arrow::Flight::Action.new("big").to_proto, end_stream: true)

          dec = Arrow::Flight::H2Grpc::GrpcMessageDecoder.new
          msgs = [] of Bytes
          data_frames = 0
          loop do
            f = Arrow::Flight::H2Grpc.read_frame(socket).not_nil!
            case f.type
            when Arrow::Flight::H2Grpc::FRAME_DATA
              next unless f.stream_id == 1_u32
              f.payload.size.should be <= 512
              data_frames += 1
              dec.push(f.payload)
              dec.each_message { |m| msgs << m }
              Arrow::Flight::H2Grpc.write_window_update(socket, 0_u32, f.payload.size.to_u32)
              Arrow::Flight::H2Grpc.write_window_update(socket, 1_u32, f.payload.size.to_u32)
            when Arrow::Flight::H2Grpc::FRAME_HEADERS
              break if f.stream_id == 1_u32 && f.end_stream?
            end
          end
          data_frames.should be >= 8
          msgs.size.should eq(1)
          String.new(Arrow::Flight::ActionResult.from_proto(msgs[0]).body).should eq(payload_str)

          Arrow::Flight::H2Grpc.write_frame(socket, Arrow::Flight::H2Grpc::FRAME_HEADERS, Arrow::Flight::H2Grpc::FLAG_END_HEADERS, 3_u32, hdrs)
          Arrow::Flight::H2Grpc.write_frame(socket, Arrow::Flight::H2Grpc::FRAME_HEADERS, Arrow::Flight::H2Grpc::FLAG_END_HEADERS, 5_u32, hdrs)

          rst_code : UInt32? = nil
          5.times do
            f = Arrow::Flight::H2Grpc.read_frame(socket).not_nil!
            if f.type == Arrow::Flight::H2Grpc::FRAME_RST_STREAM && f.stream_id == 5_u32
              rst_code = Arrow::Flight::H2Grpc.parse_rst_stream(f.payload)
              break
            end
          end
          rst_code.should eq(Arrow::Flight::H2Grpc::ERR_REFUSED_STREAM)
        ensure
          socket.close rescue nil
          server.stop
          service.release
        end
      end
    end

    it "supports end-to-end zstd compression, concurrent multiplexed RPCs without head-of-line blocking, and streaming DoGet early close" do
      with_checked_pool do |pool|
        ctx = Fiber::ExecutionContext::Parallel.new("flight-mux-spec", maximum: 4)
        schema = Arrow::Schema.new([
          Arrow::Field.new("v", Arrow::DataType.int64, nullable: false),
        ])
        batches_in = (0...10).map do |i|
          Arrow::RecordBatch.new(schema, [
            Arrow::Int64Array.from_values([i.to_i64, (i + 100).to_i64], pool: pool),
          ] of Arrow::ColumnArray)
        end

        service = TestFlightService.new
        service.register_table("nums", schema, batches_in)
        batches_in.each(&.release)

        slow_gate = Channel(Nil).new(1)
        service.register_action("slow") do |_|
          slow_gate.receive?
          [Arrow::Flight::ActionResult.new("slow_done".to_slice)]
        end
        service.register_action("fast") do |_|
          [Arrow::Flight::ActionResult.new("fast_done".to_slice)]
        end

        server = Arrow::Flight::FlightServer.new(
          service,
          host: "127.0.0.1",
          port: 0,
          pool: pool,
          exec_ctx: ctx,
          compression: "zstd",
        )
        server.start

        client = Arrow::Flight::FlightClient.connect("127.0.0.1", server.port, compression: "zstd")
        begin
          slow_res_ch = Channel(String).new(1)
          spawn do
            res = client.do_action(Arrow::Flight::Action.new("slow"))
            slow_res_ch.send(String.new(res[0].body))
          end

          Fiber.yield
          fast_res = client.do_action(Arrow::Flight::Action.new("fast"))
          String.new(fast_res[0].body).should eq("fast_done")

          slow_gate.send(nil)
          slow_res_ch.receive.should eq("slow_done")

          # Streaming DoGet: read 1 batch and close early (sends RST_STREAM)
          stream = client.do_get(Arrow::Flight::Ticket.new("table:nums"), pool)
          first = stream.next_batch.not_nil!
          first.row_count.should eq(2)
          first.release
          stream.close

          health = client.do_action(Arrow::Flight::Action.new("health"))
          String.new(health[0].body).should eq("ok")
        ensure
          slow_gate.close rescue nil
          client.close
          server.stop
          service.release
        end
      end
    end

    it "supports TLS and mTLS (mutual TLS with ALPN h2), AuthContext interceptors, idle timeout, and FlightClientPool reconnect" do
      with_checked_pool do |pool|
        tmp_dir = File.tempname("arrow_flight_mtls")
        Dir.mkdir_p(tmp_dir)
        ca_key = File.join(tmp_dir, "ca.key")
        ca_crt = File.join(tmp_dir, "ca.crt")
        srv_key = File.join(tmp_dir, "srv.key")
        srv_csr = File.join(tmp_dir, "srv.csr")
        srv_crt = File.join(tmp_dir, "srv.crt")
        cli_key = File.join(tmp_dir, "cli.key")
        cli_csr = File.join(tmp_dir, "cli.csr")
        cli_crt = File.join(tmp_dir, "cli.crt")
        ext_file = File.join(tmp_dir, "ext.cnf")
        File.write(ext_file, "subjectAltName=IP:127.0.0.1,DNS:localhost\n")

        begin
          Process.run("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", ca_key, "-out", ca_crt, "-days", "1", "-subj", "/CN=ArrowFlightTestCA"], error: Process::Redirect::Close).success?.should be_true
          Process.run("openssl", ["req", "-newkey", "rsa:2048", "-nodes", "-keyout", srv_key, "-out", srv_csr, "-subj", "/CN=127.0.0.1"], error: Process::Redirect::Close).success?.should be_true
          Process.run("openssl", ["x509", "-req", "-in", srv_csr, "-CA", ca_crt, "-CAkey", ca_key, "-CAcreateserial", "-out", srv_crt, "-days", "1", "-extfile", ext_file], error: Process::Redirect::Close).success?.should be_true
          Process.run("openssl", ["req", "-newkey", "rsa:2048", "-nodes", "-keyout", cli_key, "-out", cli_csr, "-subj", "/CN=ArrowFlightClient"], error: Process::Redirect::Close).success?.should be_true
          Process.run("openssl", ["x509", "-req", "-in", cli_csr, "-CA", ca_crt, "-CAkey", ca_key, "-CAcreateserial", "-out", cli_crt, "-days", "1"], error: Process::Redirect::Close).success?.should be_true

          srv_tls = OpenSSL::SSL::Context::Server.new
          srv_tls.certificate_chain = srv_crt
          srv_tls.private_key = srv_key
          srv_tls.ca_certificates = ca_crt
          srv_tls.verify_mode = OpenSSL::SSL::VerifyMode::PEER | OpenSSL::SSL::VerifyMode::FAIL_IF_NO_PEER_CERT

          cli_tls = OpenSSL::SSL::Context::Client.new
          cli_tls.certificate_chain = cli_crt
          cli_tls.private_key = cli_key
          cli_tls.ca_certificates = ca_crt
          cli_tls.verify_mode = OpenSSL::SSL::VerifyMode::PEER

          ctx = Fiber::ExecutionContext::Parallel.new("flight-mtls-spec", maximum: 2)
          service = TestFlightService.new
          service.register_action("whoami") do |_|
            auth = Arrow::Flight::AuthContext.current
            tenant = Arrow::Flight::RequestContext.current.try(&.tenant_id) || "none"
            [Arrow::Flight::ActionResult.new("#{auth.try(&.principal)}:#{tenant}".to_slice)]
          end

          auth_ctx_cb = ->(hdrs : Hash(String, String)) : Arrow::Flight::AuthContext? do
            if hdrs["authorization"]? == "Bearer secret-tok"
              Arrow::Flight::AuthContext.new("svc-ingester", tenant_id: hdrs["x-tenant-id"]? || "acme")
            else
              nil
            end
          end

          server = Arrow::Flight::FlightServer.new(
            service,
            host: "127.0.0.1",
            port: 0,
            pool: pool,
            exec_ctx: ctx,
            tls_context: srv_tls,
            auth_context_handler: auth_ctx_cb,
            idle_timeout: 80.milliseconds,
          )
          server.uri.should start_with("grpc+tls://")
          server.start

          client_pool = Arrow::Flight::FlightClientPool.new(
            max_per_endpoint: 4,
            idle_timeout: 5.seconds,
            tls_context: cli_tls,
            auth_token: "secret-tok",
            headers: {"x-tenant-id" => "tenant-42"},
          )
          begin
            who = client_pool.with_client("127.0.0.1", server.port) do |c|
              String.new(c.do_action(Arrow::Flight::Action.new("whoami"))[0].body)
            end
            who.should eq("svc-ingester:tenant-42")
            client_pool.idle_count("127.0.0.1", server.port).should eq(1)

            who2 = client_pool.with_client("127.0.0.1", server.port) do |c|
              String.new(c.do_action(Arrow::Flight::Action.new("whoami"), headers: {"x-tenant-id" => "tenant-99"})[0].body)
            end
            who2.should eq("svc-ingester:tenant-99")

            sleep 120.milliseconds
            who3 = client_pool.with_client("127.0.0.1", server.port) do |c|
              String.new(c.do_action(Arrow::Flight::Action.new("whoami"))[0].body)
            end
            who3.should eq("svc-ingester:tenant-42")

            bad_client = Arrow::Flight::FlightClient.connect("127.0.0.1", server.port, tls_context: cli_tls, auth_token: "wrong")
            begin
              expect_raises(Arrow::Error, /grpc-status=16/) do
                bad_client.do_action(Arrow::Flight::Action.new("whoami"))
              end
            ensure
              bad_client.close
            end
          ensure
            client_pool.close
            server.stop
            service.release
          end
        ensure
          FileUtils.rm_rf(tmp_dir)
        end
      end
    end

    it "multiplexes 16 concurrent FlightClientPool#do_get RPCs over 1 single TCP connection and scales out only past max_streams_per_conn" do
      with_checked_pool do |server_pool|
        with_checked_pool do |client_pool|
          ctx = Fiber::ExecutionContext::Parallel.new("flight-pool-mux", maximum: 4)
          schema = Arrow::Schema.new([
            Arrow::Field.new("v", Arrow::DataType.int64, nullable: false),
          ])
          service = TestFlightService.new
          16.times do |i|
            b = Arrow::RecordBatch.new(schema, [
              Arrow::Int64Array.from_values([(i * 100).to_i64], pool: server_pool),
            ] of Arrow::ColumnArray)
            service.register_table("item_#{i}", schema, [b])
            b.release
          end

          server = Arrow::Flight::FlightServer.new(
            service,
            host: "127.0.0.1",
            port: 0,
            pool: server_pool,
            exec_ctx: ctx,
            max_concurrent_streams: 128_u32,
          )
          server.start

          mux_pool = Arrow::Flight::FlightClientPool.new(
            max_per_endpoint: 4,
            max_streams_per_conn: 64,
            idle_timeout: 50.milliseconds,
          )
          begin
            n = 16
            gate = Channel(Nil).new(n)
            release_gate = Channel(Nil).new(n)
            results = Channel({Int32, Int64}).new(n)

            n.times do |i|
              ctx.spawn do
                ticket = Arrow::Flight::Ticket.new("table:item_#{i}")
                stream = mux_pool.do_get("127.0.0.1", server.port, ticket, client_pool)
                begin
                  gate.send(nil)
                  release_gate.receive
                  batches = stream.collect_batches
                  begin
                    sum = 0_i64
                    batches.each do |b|
                      arr = b["v"].as(Arrow::Int64Array)
                      b.row_count.times { |r| sum += arr[r].not_nil! }
                    end
                    results.send({i, sum})
                  ensure
                    batches.each(&.release)
                  end
                ensure
                  stream.close
                end
              end
            end

            n.times { gate.receive }
            mux_pool.active_stream_count("127.0.0.1", server.port).should eq(16)
            mux_pool.connection_count("127.0.0.1", server.port).should eq(1)
            server.total_connections.should eq(1_i64)

            n.times { release_gate.send(nil) }
            got = {} of Int32 => Int64
            n.times do
              idx, val = results.receive
              got[idx] = val
            end

            n.times do |i|
              got[i].should eq((i * 100).to_i64)
            end

            server.total_connections.should eq(1_i64)
            mux_pool.active_stream_count("127.0.0.1", server.port).should eq(0)
            mux_pool.connection_count("127.0.0.1", server.port).should eq(1)
            mux_pool.idle_count("127.0.0.1", server.port).should eq(1)

            sleep 70.milliseconds
            mux_pool.evict_idle.should eq(1)
            mux_pool.connection_count("127.0.0.1", server.port).should eq(0)

            small_pool = Arrow::Flight::FlightClientPool.new(
              max_per_endpoint: 4,
              max_streams_per_conn: 2,
              idle_timeout: 5.seconds,
            )
            begin
              g2 = Channel(Nil).new(4)
              r2 = Channel(Nil).new(4)
              d2 = Channel(Nil).new(4)
              4.times do |i|
                ctx.spawn do
                  st = small_pool.do_get("127.0.0.1", server.port, Arrow::Flight::Ticket.new("table:item_#{i}"), client_pool)
                  begin
                    g2.send(nil)
                    r2.receive
                    bs = st.collect_batches
                    bs.each(&.release)
                  ensure
                    st.close
                    d2.send(nil)
                  end
                end
              end
              4.times { g2.receive }
              small_pool.active_stream_count("127.0.0.1", server.port).should eq(4)
              small_pool.connection_count("127.0.0.1", server.port).should eq(2)
              4.times { r2.send(nil) }
              4.times { d2.receive }
              small_pool.active_stream_count("127.0.0.1", server.port).should eq(0)
              small_pool.idle_count("127.0.0.1", server.port).should eq(2)
            ensure
              small_pool.close
            end
          ensure
            mux_pool.close
            server.stop
            service.release
          end
        end
      end
    end

    it "applies per-stream backpressure without deadlocking sibling multiplexed streams or large messages" do
      with_checked_pool do |server_pool|
        with_checked_pool do |client_pool|
          ctx = Fiber::ExecutionContext::Parallel.new("flight-mux-bp", maximum: 4)
          schema = Arrow::Schema.new([
            Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
            Arrow::Field.new("payload", Arrow::DataType.utf8_view, nullable: false),
          ])
          pad = "x" * 256
          batches_in = (0...48).map do |b_idx|
            ids = Array(Int64).new(12) { |r| (b_idx * 12 + r).to_i64 }
            strs = Array(String).new(12) { |r| "#{b_idx}-#{r}-#{pad}" }
            Arrow::RecordBatch.new(schema, [
              Arrow::Int64Array.from_values(ids, pool: server_pool),
              Arrow::Utf8ViewArray.from_values(strs, pool: server_pool),
            ] of Arrow::ColumnArray)
          end

          service = TestFlightService.new
          service.register_table("big_stream", schema, batches_in)
          batches_in.each(&.release)

          large_payload = "Z" * 24_576
          service.register_action("large_msg") { |_| [Arrow::Flight::ActionResult.new(large_payload.to_slice)] }

          server = Arrow::Flight::FlightServer.new(
            service,
            host: "127.0.0.1",
            port: 0,
            pool: server_pool,
            exec_ctx: ctx,
            max_concurrent_streams: 64_u32,
          )
          server.start

          client = Arrow::Flight::FlightClient.connect(
            "127.0.0.1",
            server.port,
            initial_window: 8_192_u32,
            stream_channel_capacity: 2,
          )
          begin
            paused_stream = client.do_get(Arrow::Flight::Ticket.new("table:big_stream"), client_pool)
            begin
              sleep 40.milliseconds

              5.times do
                health = client.do_action(Arrow::Flight::Action.new("health"))
                String.new(health[0].body).should eq("ok")
              end

              big_res = client.do_action(Arrow::Flight::Action.new("large_msg"))
              String.new(big_res[0].body).should eq(large_payload)

              total_rows = 0_i64
              drained = paused_stream.collect_batches
              begin
                drained.each { |b| total_rows += b.row_count }
              ensure
                drained.each(&.release)
              end
              total_rows.should eq(48_i64 * 12_i64)
            ensure
              paused_stream.close
            end
          ensure
            client.close
            server.stop
            service.release
          end
        end
      end
    end

    it "keeps shared multiplexed FlightClient alive on IO::TimeoutError and enforces single-flight max_per_endpoint on burst reconnects" do
      with_checked_pool do |server_pool|
        with_checked_pool do |_client_pool|
          ctx = Fiber::ExecutionContext::Parallel.new("flight-pool-to", maximum: 4)
          service = TestFlightService.new

          hang_gate = Channel(Nil).new(1)
          service.register_action("hang") do |_|
            select
            when hang_gate.receive?
            when timeout(10.seconds)
            end
            [Arrow::Flight::ActionResult.new("late".to_slice)]
          end
          service.register_action("medium") do |_|
            sleep 30.milliseconds
            [Arrow::Flight::ActionResult.new("med_ok".to_slice)]
          end

          server = Arrow::Flight::FlightServer.new(
            service,
            host: "127.0.0.1",
            port: 0,
            pool: server_pool,
            exec_ctx: ctx,
            max_concurrent_streams: 128_u32,
          )
          server.start

          fpool = Arrow::Flight::FlightClientPool.new(
            max_per_endpoint: 2,
            max_streams_per_conn: 64,
            # Generous relative to the 30 ms "medium" action: on starved CI hosts that sleep alone
            # was measured to take up to 150 ms.
            read_timeout: 1.second,
            idle_timeout: 10.seconds,
          )
          begin
            ok1 = fpool.with_client("127.0.0.1", server.port) do |c|
              String.new(c.do_action(Arrow::Flight::Action.new("health"))[0].body)
            end
            ok1.should eq("ok")
            server.total_connections.should eq(1_i64)

            med_ch = Channel(String | Exception).new(1)
            ctx.spawn do
              begin
                res = fpool.with_client("127.0.0.1", server.port) do |c|
                  String.new(c.do_action(Arrow::Flight::Action.new("medium"))[0].body)
                end
                med_ch.send(res)
              rescue ex
                med_ch.send(ex)
              end
            end

            expect_raises(IO::TimeoutError) do
              fpool.with_client("127.0.0.1", server.port) do |c|
                c.do_action(Arrow::Flight::Action.new("hang"))
              end
            end

            med_ch.receive.should eq("med_ok")
            fpool.connection_count("127.0.0.1", server.port).should eq(1)
            server.total_connections.should eq(1_i64)
            fpool.active_stream_count("127.0.0.1", server.port).should eq(0)

            ok2 = fpool.with_client("127.0.0.1", server.port) do |c|
              String.new(c.do_action(Arrow::Flight::Action.new("health"))[0].body)
            end
            ok2.should eq("ok")
            server.total_connections.should eq(1_i64)
          ensure
            hang_gate.close rescue nil
            fpool.close
            server.stop
          end

          short_idle_server = Arrow::Flight::FlightServer.new(
            service,
            host: "127.0.0.1",
            port: 0,
            pool: server_pool,
            exec_ctx: ctx,
            idle_timeout: 50.milliseconds,
            max_concurrent_streams: 128_u32,
          )
          short_idle_server.start

          burst_pool = Arrow::Flight::FlightClientPool.new(
            max_per_endpoint: 2,
            max_streams_per_conn: 64,
            idle_timeout: 10.seconds,
          )
          begin
            burst_pool.with_client("127.0.0.1", short_idle_server.port) do |c|
              String.new(c.do_action(Arrow::Flight::Action.new("health"))[0].body).should eq("ok")
            end
            short_idle_server.total_connections.should eq(1_i64)

            sleep 90.milliseconds

            n = 32
            done = Channel(String | Exception).new(n)
            n.times do
              ctx.spawn do
                begin
                  res = burst_pool.with_client("127.0.0.1", short_idle_server.port) do |c|
                    String.new(c.do_action(Arrow::Flight::Action.new("health"))[0].body)
                  end
                  done.send(res)
                rescue ex
                  done.send(ex)
                end
              end
            end

            n.times do
              done.receive.should eq("ok")
            end
            burst_pool.connection_count("127.0.0.1", short_idle_server.port).should be <= 2
            short_idle_server.total_connections.should be <= 3_i64
            burst_pool.active_stream_count("127.0.0.1", short_idle_server.port).should eq(0)
          ensure
            burst_pool.close
            short_idle_server.stop
            service.release
          end
        end
      end
    end

    it "raises Error instead of returning silent nil when a DoGet stream closes without a StreamTrailer" do
      with_checked_pool do |pool|
        schema = Arrow::Schema.new([
          Arrow::Field.new("v", Arrow::DataType.int64, nullable: false),
        ])
        batch = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        ] of Arrow::ColumnArray)
        schema_fd = Arrow::Flight::FlightData.new(data_header: Arrow::Flight::WireCodec.encode_flight_schema_header(schema)).to_proto
        rb_hdr, rb_body = Arrow::Flight::WireCodec.encode_flight_batch(batch, pool)
        batch_fd = Arrow::Flight::FlightData.new(data_header: rb_hdr, data_body: rb_body).to_proto
        batch.release

        tcp_server = TCPServer.new("127.0.0.1", 0)
        port = tcp_server.local_address.port
        srv_done = Channel(Nil).new(1)

        spawn do
          begin
            if sock = tcp_server.accept?
              begin
                preface = Bytes.new(Arrow::Flight::H2Grpc::PREFACE.size)
                sock.read_fully(preface)
                Arrow::Flight::H2Grpc.write_settings(sock)

                loop do
                  f = Arrow::Flight::H2Grpc.read_frame(sock)
                  break unless f
                  if f.type == Arrow::Flight::H2Grpc::FRAME_SETTINGS && !f.ack?
                    Arrow::Flight::H2Grpc.write_settings_ack(sock)
                  elsif f.stream_id == 1_u32 && f.end_stream?
                    hdrs = Arrow::Flight::H2Grpc::Hpack.encode_headers([
                      {":status", "200"},
                      {"content-type", "application/grpc"},
                    ])
                    Arrow::Flight::H2Grpc.write_frame(sock, Arrow::Flight::H2Grpc::FRAME_HEADERS, Arrow::Flight::H2Grpc::FLAG_END_HEADERS, 1_u32, hdrs)
                    Arrow::Flight::H2Grpc.write_grpc_message(sock, 1_u32, schema_fd, end_stream: false)
                    Arrow::Flight::H2Grpc.write_grpc_message(sock, 1_u32, batch_fd, end_stream: true)
                    break
                  end
                end
                sleep 100.milliseconds
              ensure
                sock.close rescue nil
              end
            end
          rescue
          ensure
            srv_done.send(nil)
          end
        end

        client = Arrow::Flight::FlightClient.connect("127.0.0.1", port)
        begin
          stream = client.do_get(Arrow::Flight::Ticket.new("table:x"), pool)
          begin
            msg1 = stream.next_batch.not_nil!
            msg1.row_count.should eq(2)
            msg1.release

            expect_raises(Arrow::Error, /closed unexpectedly without trailer/) do
              stream.next_batch
            end
          ensure
            stream.close
          end
        ensure
          client.close
          tcp_server.close rescue nil
          srv_done.receive?
        end
      end
    end

    it "emits standard Apache Arrow IPC v5 Flatbuffers for FlightInfo.schema and FlightData" do
      with_checked_pool do |pool|
        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: true),
          Arrow::Field.new("ts", Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, nil), nullable: false),
        ])

        enc_schema = Arrow::Flight::WireCodec.encode_schema(schema)
        IO::ByteFormat::LittleEndian.decode(UInt32, enc_schema[0, 4]).should eq(0xFFFFFFFF_u32)
        meta_len = IO::ByteFormat::LittleEndian.decode(Int32, enc_schema[4, 4])
        (meta_len % 8).should eq(0)
        enc_schema.size.should eq(8 + meta_len)
        Arrow::Flight::WireCodec.decode_schema(enc_schema).should eq(schema)

        raw_schema_hdr = Arrow::Flight::WireCodec.encode_flight_schema_header(schema)
        IO::ByteFormat::LittleEndian.decode(UInt32, raw_schema_hdr[0, 4]).should_not eq(0xFFFFFFFF_u32)
        Arrow::IPC.message_header_type(raw_schema_hdr).should eq(Arrow::IPC::MESSAGE_HEADER_SCHEMA)
        Arrow::Flight::WireCodec.decode_schema(raw_schema_hdr).should eq(schema)

        batch = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([10_i64, 20_i64], pool: pool).as(Arrow::ColumnArray),
          Arrow::Utf8ViewArray.from_nullable(["alpha", nil], pool: pool).as(Arrow::ColumnArray),
          Arrow::Int64Array.from_values([100_i64, 200_i64], pool: pool, data_type: Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, nil)).as(Arrow::ColumnArray),
        ])
        begin
          rb_hdr, rb_body = Arrow::Flight::WireCodec.encode_flight_batch(batch, pool)
          IO::ByteFormat::LittleEndian.decode(UInt32, rb_hdr[0, 4]).should_not eq(0xFFFFFFFF_u32)
          Arrow::IPC.message_header_type(rb_hdr).should eq(Arrow::IPC::MESSAGE_HEADER_RECORD_BATCH)
          (rb_body.size % 8).should eq(0)

          dec_arrow = Arrow::Flight::WireCodec.decode_flight_batch(rb_hdr, rb_body, schema, pool)
          begin
            dec_arrow[0].as(Arrow::Int64Array).to_a.should eq([10_i64, 20_i64])
            dec_arrow[1].as(Arrow::Utf8ViewArray).to_a.should eq(["alpha", nil])
            dec_arrow[2].as(Arrow::Int64Array).to_a.should eq([100_i64, 200_i64])
          ensure
            dec_arrow.release
          end
        ensure
          batch.release
        end
      end
    end

    it "fast-fails FlightClientPool dials during dial_failure_backoff after a connection error" do
      with_checked_pool do |pool|
        probe = TCPServer.new("127.0.0.1", 0)
        dead_port = probe.local_address.port
        probe.close

        fpool = Arrow::Flight::FlightClientPool.new(
          read_timeout: 500.milliseconds,
          write_timeout: 500.milliseconds,
          dial_failure_backoff: 2.seconds,
        )
        begin
          ticket = Arrow::Flight::Ticket.new("table:missing")
          expect_raises(Exception) do
            fpool.do_get("127.0.0.1", dead_port, ticket, pool)
          end

          t0 = Time.instant
          expect_raises(IO::Error, /dial-failure backoff/) do
            fpool.do_get("127.0.0.1", dead_port, ticket, pool)
          end
          (Time.instant - t0).should be < 200.milliseconds
        ensure
          fpool.close
        end
      end
    end
  end

  describe "Pooled NativeByteBuffer & Zero-GC HTTP/2 gRPC Framing" do
    it "checks out, reuses, caps pooled count, and evicts oversized buffers in H2Grpc::BufferPool" do
      Arrow::Flight::H2Grpc::BufferPool.clear
      Arrow::Flight::H2Grpc::BufferPool.pooled_count.should eq(0)

      b1 = Arrow::Flight::H2Grpc::BufferPool.checkout(256)
      b1.write("flight-frame".to_slice)
      b1.size.should eq(12)
      Arrow::Flight::H2Grpc::BufferPool.checkin(b1)
      Arrow::Flight::H2Grpc::BufferPool.pooled_count.should eq(1)

      b2 = Arrow::Flight::H2Grpc::BufferPool.checkout(256)
      b2.same?(b1).should be_true
      b2.size.should eq(0)
      Arrow::Flight::H2Grpc::BufferPool.checkin(b2)
      Arrow::Flight::H2Grpc::BufferPool.pooled_count.should eq(1)

      huge = Arrow::Flight::H2Grpc::BufferPool.checkout(5 * 1024 * 1024)
      Arrow::Flight::H2Grpc::BufferPool.checkin(huge)
      Arrow::Flight::H2Grpc::BufferPool.pooled_count.should eq(1)

      many = Array(Arrow::Flight::H2Grpc::NativeByteBuffer).new(Arrow::Flight::H2Grpc::BufferPool::MAX_POOLED + 4) do
        Arrow::Flight::H2Grpc::BufferPool.checkout(512)
      end
      many.each { |b| Arrow::Flight::H2Grpc::BufferPool.checkin(b) }
      Arrow::Flight::H2Grpc::BufferPool.pooled_count.should eq(Arrow::Flight::H2Grpc::BufferPool::MAX_POOLED)
    end

    it "is 100% fiber-safe and thread-safe under concurrent gzip/zstd with_decompressed and pooled GrpcMessageDecoder" do
      fiber_count = 10
      iters = 20
      done = Channel(Exception?).new(fiber_count)

      fiber_count.times do |f|
        raw = ("flight-worker-#{f}-payload-" * 500).to_slice
        enc = f.even? ? "zstd" : "gzip"
        framed = Arrow::Flight::H2Grpc.encode_grpc_message(raw, compression: enc)
        comp = enc == "zstd" ? Arrow::Flight::H2Grpc::Zstd.compress(raw) : Arrow::Flight::H2Grpc::Gzip.compress(raw)

        spawn do
          err : Exception? = nil
          begin
            iters.times do |iter|
              if enc == "zstd"
                Arrow::Flight::H2Grpc::Zstd.with_decompressed(comp) do |out_bytes|
                  raise "Zstd mismatch in fiber #{f}" unless out_bytes == raw
                end
              else
                Arrow::Flight::H2Grpc::Gzip.with_decompressed(comp) do |out_bytes|
                  raise "Gzip mismatch in fiber #{f}" unless out_bytes == raw
                end
              end

              dec = Arrow::Flight::H2Grpc::GrpcMessageDecoder.new(gzip: enc == "gzip", encoding: enc)
              begin
                got = [] of Bytes
                split_pt = Math.min(framed.size // 2, 17)
                dec.push_and_each_pooled_message(framed[0, split_pt]) do |pm|
                  begin
                    got << pm.to_gc_bytes
                  ensure
                    pm.release
                  end
                end
                dec.push_and_each_pooled_message(framed[split_pt..]) do |pm|
                  begin
                    got << pm.to_gc_bytes
                  ensure
                    pm.release
                  end
                end
                raise "Bad pooled decode count in fiber #{f}" unless got.size == 1 && got[0] == raw
              ensure
                dec.close
              end
              Fiber.yield if (iter & 3) == 0
            end
          rescue ex
            err = ex
          ensure
            done.send(err)
          end
        end
      end

      fiber_count.times do
        if ex = done.receive
          raise ex
        end
      end
    end

    it "streams concurrent multiplexed DoGet RPCs over reused buffers with zero data corruption" do
      with_checked_pool do |server_pool|
        with_checked_pool do |client_pool|
          schema = Arrow::Schema.new([
            Arrow::Field.new("id", Arrow::DataType.int64, false),
            Arrow::Field.new("tag", Arrow::DataType.utf8_view, false),
          ])
          service = TestFlightService.new
          4.times do |t|
            ids = Array(Int64).new(500) { |i| (t * 1000 + i).to_i64 }
            tags = Array(String).new(500) { |i| "tbl-#{t}-row-#{i}" }
            batch = Arrow::RecordBatch.new(schema, [
              Arrow::Int64Array.from_values(ids, pool: server_pool),
              Arrow::Utf8ViewArray.from_values(tags, pool: server_pool),
            ] of Arrow::ColumnArray)
            service.register_table("tbl_#{t}", schema, [batch])
            batch.release
          end

          server = Arrow::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: server_pool, compression: "zstd")
          server.start
          client = Arrow::Flight::FlightClient.connect("127.0.0.1", server.port, compression: "zstd")

          begin
            done = Channel(Exception?).new(8)
            8.times do |worker|
              t = worker % 4
              ticket = Arrow::Flight::Ticket.new("table:tbl_#{t}".to_slice)
              spawn do
                err : Exception? = nil
                begin
                  5.times do
                    stream = client.do_get(ticket, pool: client_pool)
                    total = 0
                    begin
                      stream.each_batch do |b|
                        begin
                          id_col = b[0].as(Arrow::Int64Array)
                          tag_col = b[1].as(Arrow::Utf8ViewArray)
                          b.row_count.times do |r|
                            expected_id = (t * 1000 + total + r).to_i64
                            if id_col[r] != expected_id || tag_col[r] != "tbl-#{t}-row-#{total + r}"
                              raise "Data corruption in worker #{worker} row #{total + r}"
                            end
                          end
                          total += b.row_count
                        ensure
                          b.release
                        end
                      end
                    ensure
                      stream.close
                    end
                    raise "Expected 500 rows, got #{total}" unless total == 500
                  end
                rescue ex
                  err = ex
                ensure
                  done.send(err)
                end
              end
            end

            8.times do
              if ex = done.receive
                raise ex
              end
            end
          ensure
            client.close
            server.stop
            service.release
          end
        end
      end
    end

    it "cleanly closes Flight DoGet stream on early-exit with_batches &.first(1) with zero leaks" do
      with_checked_pool do |server_pool|
        with_checked_pool do |client_pool|
          schema = Arrow::Schema.new([
            Arrow::Field.new("id", Arrow::DataType.int64, false),
          ])
          batches = (0...4).map do |b|
            Arrow::RecordBatch.new(schema, [
              Arrow::Int64Array.from_values([b.to_i64 * 10_i64, b.to_i64 * 10_i64 + 1_i64], pool: server_pool),
            ] of Arrow::ColumnArray)
          end

          service = TestFlightService.new
          service.register_table("multi_batches", schema, batches)
          batches.each(&.release)

          server = Arrow::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: server_pool)
          server.start
          client = Arrow::Flight::FlightClient.connect("127.0.0.1", server.port)
          begin
            ticket = Arrow::Flight::Ticket.new("table:multi_batches".to_slice)
            first_ids = client.do_get(ticket, pool: client_pool).with_batches do |cursor|
              cursor.first(1).map { |b| b[0].as(Arrow::Int64Array).to_a }.to_a
            end
            first_ids.should eq([[0_i64, 1_i64]])
          ensure
            client.close
            server.stop
            service.release
          end
        end
      end
    end
  end
end
