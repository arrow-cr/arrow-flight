require "./spec_helper"
require "file_utils"

describe "Querious Arrow Flight HTTP/2 gRPC Server & Client" do
  it "executes ListFlights, GetFlightInfo, DoGet SQL, DoPut ingestion, and DoAction over live TCP HTTP/2 gRPC" do
    with_checked_pool do |server_pool|
      with_checked_pool do |client_pool|
        ctx = Fiber::ExecutionContext::Parallel.new("flight-spec", maximum: 2)
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: server_pool, execution_context: ctx))

        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
        ])
        b1 = Querious::Columnar::RecordBatch.new(schema, [
          Querious::Columnar::Utf8ViewArray.from_values(["east", "west", "east"], pool: server_pool),
          Querious::Columnar::Float64Array.from_values([10.0, 50.0, 30.0], pool: server_pool),
        ] of Querious::Columnar::ColumnArray)
        sales_tbl = session.register_batches("sales", schema, [b1])

        service = Querious::Flight::QueriousFlightService.new(session)
        service.register_action("ping") { |body| [Querious::Flight::ActionResult.new("pong:#{String.new(body)}".to_slice)] }

        server = Querious::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: server_pool, exec_ctx: ctx)
        server.start

        client = Querious::Flight::FlightClient.connect("127.0.0.1", server.port)
        begin
          # 1. ListFlights & GetSchema
          flights = client.list_flights
          flights.size.should eq(1)
          flights[0].descriptor.path.should eq(["sales"])

          schema_res = client.get_schema(Querious::Flight::FlightDescriptor.for_path(["sales"]))
          Querious::Flight::WireCodec.decode_schema(schema_res.schema).column_names.should eq(["region", "amount"])

          # 2. GetFlightInfo + DoGet for a SQL aggregation query
          sql = "SELECT region, SUM(amount) AS total, COUNT(*) AS cnt FROM sales GROUP BY region ORDER BY total DESC"
          info = client.get_flight_info(Querious::Flight::FlightDescriptor.for_command(sql))
          info.endpoints.size.should eq(1)
          out_schema = Querious::Flight::WireCodec.decode_schema(info.schema_bytes)
          out_schema.column_names.should eq(["region", "total", "cnt"])

          stream = client.do_get(info.endpoints[0].ticket, client_pool)
          batches = stream.collect_batches
          batches.size.should eq(1)
          batches[0]["region"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["west", "east"])
          batches[0]["total"].as(Querious::Columnar::Float64Array).to_a.should eq([50.0, 40.0])
          batches[0]["cnt"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64])
          batches.each(&.release)

          # 3. DoPut: upload new columnar batches from client -> server table "ingested"
          put_batch = Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Utf8ViewArray.from_values(["north", "south"], pool: client_pool),
            Querious::Columnar::Float64Array.from_values([100.0, 200.0], pool: client_pool),
          ] of Querious::Columnar::ColumnArray)
          put_src = Querious::Physical::MemorySourceExec.new(schema, [put_batch])
          put_stream = put_src.execute(0, Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: client_pool)))

          put_results = client.do_put(Querious::Flight::FlightDescriptor.for_path(["ingested"]), put_stream, client_pool)
          put_results.size.should eq(1)
          String.new(put_results[0].app_metadata).should eq("rows=2")
          put_batch.release

          # Immediately query the newly ingested table via SQL DoGet!
          ingested_info = client.get_flight_info(Querious::Flight::FlightDescriptor.for_command("SELECT SUM(amount) AS s FROM ingested"))
          ingested_batches = client.do_get(ingested_info.endpoints[0].ticket, client_pool).collect_batches
          ingested_batches[0]["s"].as(Querious::Columnar::Float64Array).to_a.should eq([300.0])
          ingested_batches.each(&.release)

          # 4. DoAction (built-in + custom)
          health = client.do_action(Querious::Flight::Action.new("health"))
          String.new(health[0].body).should eq("ok")

          pong = client.do_action(Querious::Flight::Action.new("ping", "hello".to_slice))
          String.new(pong[0].body).should eq("pong:hello")

          # 5. Error propagation over gRPC trailers
          expect_raises(Querious::Error, /grpc-status=13/) do
            client.get_flight_info(Querious::Flight::FlightDescriptor.for_command("SELECT * FROM nonexistent_table"))
          end
        ensure
          client.close
          server.stop
          service.release_ingested
          sales_tbl.release
        end
      end
    end
  end

  describe "RFC 7541 HPACK Huffman, Static/Dynamic Table, & HTTP/2 Framing" do
    it "decodes RFC 7541 Huffman test vectors and gRPC paths" do
      huff = Querious::Flight::H2Grpc::Hpack::Huffman

      huff.decode("f1e3c2e5f23a6ba0ab90f4ff".hexbytes).should eq("www.example.com")
      huff.decode("a8eb10649cbf".hexbytes).should eq("no-cache")
      huff.decode("25a849e95ba97d7f".hexbytes).should eq("custom-key")
      huff.decode("25a849e95bb8e8b4bf".hexbytes).should eq("custom-value")
      huff.decode("1d75d0620d263d4c4d6564".hexbytes).should eq("application/grpc")
      huff.decode("6076587f0bcb41a69d2bd761d2721e85f0d069a74ee2d9dcc42b188a9c341a69d392a94f".hexbytes).should eq(
        "/arrow.flight.protocol.FlightService/GetFlightInfo"
      )

      # Verify encode -> decode round-trip on gRPC headers and high bytes
      ["application/grpc", "/arrow.flight.protocol.FlightService/Handshake", "tonic/0.12.3", ""].each do |sample|
        huff.decode(huff.encode(sample)).should eq(sample)
      end

      # Reject invalid non-EOS (0-bit) trailing padding
      expect_raises(Querious::Error, /Huffman/) do
        huff.decode(Bytes[0xf1_u8, 0xe3_u8, 0xc2_u8, 0xe5_u8, 0xf2_u8, 0x3a_u8, 0x6b_u8, 0xa0_u8, 0xab_u8, 0x90_u8, 0xf4_u8, 0xfe_u8])
      end
    end

    it "supports complete 61-entry RFC 7541 static table and dynamic table insertion, lookup, and eviction" do
      Querious::Flight::H2Grpc::Hpack::STATIC_TABLE.size.should eq(61)
      Querious::Flight::H2Grpc::Hpack::STATIC_TABLE[1].should eq({":authority", ""})
      Querious::Flight::H2Grpc::Hpack::STATIC_TABLE[16].should eq({"accept-encoding", "gzip, deflate"})
      Querious::Flight::H2Grpc::Hpack::STATIC_TABLE[61].should eq({"www-authenticate", ""})

      # RFC 7541 C.4.1 -> C.4.2 stateful Huffman + dynamic table sequence
      decoder = Querious::Flight::H2Grpc::Hpack::Decoder.new(max_table_size: 256)

      # Request 1 (RFC 7541 C.4.1): :method GET, :scheme http, :path /, :authority www.example.com (indexed in dynamic table at 62)
      req1_block = "828684418cf1e3c2e5f23a6ba0ab90f4ff".hexbytes
      h1 = decoder.decode(req1_block)
      h1.should eq({
        ":method"    => "GET",
        ":scheme"    => "http",
        ":path"      => "/",
        ":authority" => "www.example.com",
      })
      decoder.dynamic_table.size.should eq(1)
      decoder.current_size.should eq(":authority".bytesize + "www.example.com".bytesize + 32) # 57

      # Request 2 (RFC 7541 C.4.2): reuses dynamic index 62 (:authority) + adds cache-control: no-cache at 62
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
      decoder.current_size.should eq(57 + ("cache-control".bytesize + "no-cache".bytesize + 32)) # 110

      # Dynamic table size update (0x20 | 60 -> max_table_size = 60, evicts oldest entry :authority)
      # Entry 1 ("cache-control", "no-cache") = 53 bytes <= 60; Entry 2 (":authority", "www.example.com") = 57 bytes -> evicted
      size_update = IO::Memory.new
      size_update.write_byte(0x20_u8 | 31_u8) # 5-bit max prefix = 31
      size_update.write_byte((60 - 31).to_u8)
      decoder.decode(size_update.to_slice)
      decoder.max_table_size.should eq(60)
      decoder.dynamic_table.size.should eq(1)
      decoder.lookup(62).should eq({"cache-control", "no-cache"})
      decoder.lookup(63).should be_nil

      # Inserting another 40-byte entry evicts "cache-control" since 53 + 40 > 60
      decoder.insert("x-id", "1234")
      decoder.dynamic_table.size.should eq(1)
      decoder.lookup(62).should eq({"x-id", "1234"})
      decoder.current_size.should eq(40)

      # Inserting an oversized entry (> max_table_size) clears the dynamic table per RFC 7541 4.4
      decoder.insert("x-huge", "a" * 50)
      decoder.dynamic_table.should be_empty
      decoder.current_size.should eq(0)
    end

    it "strips PADDED and PRIORITY fields from HEADERS and DATA frames" do
      # Plain HEADERS
      plain = Querious::Flight::H2Grpc::Frame.new(
        Querious::Flight::H2Grpc::FRAME_HEADERS,
        Querious::Flight::H2Grpc::FLAG_END_HEADERS,
        1_u32,
        Bytes[0x83_u8, 0x86_u8]
      )
      Querious::Flight::H2Grpc.strip_headers_payload(plain).should eq(Bytes[0x83_u8, 0x86_u8])

      # PADDED HEADERS (pad_len = 3)
      padded_hdr = Querious::Flight::H2Grpc::Frame.new(
        Querious::Flight::H2Grpc::FRAME_HEADERS,
        Querious::Flight::H2Grpc::FLAG_END_HEADERS | Querious::Flight::H2Grpc::FLAG_PADDED,
        1_u32,
        Bytes[3_u8, 0x83_u8, 0x86_u8, 0_u8, 0_u8, 0_u8]
      )
      Querious::Flight::H2Grpc.strip_headers_payload(padded_hdr).should eq(Bytes[0x83_u8, 0x86_u8])

      # PRIORITY HEADERS (5-byte dependency + weight)
      prio_hdr = Querious::Flight::H2Grpc::Frame.new(
        Querious::Flight::H2Grpc::FRAME_HEADERS,
        Querious::Flight::H2Grpc::FLAG_END_HEADERS | Querious::Flight::H2Grpc::FLAG_PRIORITY,
        1_u32,
        Bytes[0x80_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x10_u8, 0x83_u8, 0x86_u8]
      )
      Querious::Flight::H2Grpc.strip_headers_payload(prio_hdr).should eq(Bytes[0x83_u8, 0x86_u8])

      # Combined PADDED + PRIORITY HEADERS
      both_hdr = Querious::Flight::H2Grpc::Frame.new(
        Querious::Flight::H2Grpc::FRAME_HEADERS,
        Querious::Flight::H2Grpc::FLAG_END_HEADERS | Querious::Flight::H2Grpc::FLAG_PADDED | Querious::Flight::H2Grpc::FLAG_PRIORITY,
        1_u32,
        Bytes[2_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x01_u8, 0xff_u8, 0x83_u8, 0x86_u8, 0x00_u8, 0x00_u8]
      )
      Querious::Flight::H2Grpc.strip_headers_payload(both_hdr).should eq(Bytes[0x83_u8, 0x86_u8])

      # PADDED DATA
      padded_data = Querious::Flight::H2Grpc::Frame.new(
        Querious::Flight::H2Grpc::FRAME_DATA,
        Querious::Flight::H2Grpc::FLAG_PADDED,
        1_u32,
        Bytes[4_u8, 'h'.ord.to_u8, 'i'.ord.to_u8, 0_u8, 0_u8, 0_u8, 0_u8]
      )
      Querious::Flight::H2Grpc.strip_data_payload(padded_data).should eq("hi".to_slice)
    end

    it "decompresses gzip-encoded gRPC messages in GrpcMessageDecoder when enabled" do
      raw_payload = "hello compressed arrow flight payload".to_slice
      gz_io = IO::Memory.new
      Compress::Gzip::Writer.open(gz_io) { |gz| gz.write(raw_payload) }
      gz_bytes = gz_io.to_slice

      framed = Bytes.new(5 + gz_bytes.size)
      framed[0] = 1_u8 # compressed = true
      IO::ByteFormat::BigEndian.encode(gz_bytes.size.to_u32, framed[1, 4])
      gz_bytes.copy_to(framed + 5)

      # With gzip: true -> decompresses cleanly
      dec = Querious::Flight::H2Grpc::GrpcMessageDecoder.new(gzip: true)
      dec.push(framed)
      msgs = [] of Bytes
      dec.each_message { |m| msgs << m }
      msgs.size.should eq(1)
      msgs[0].should eq(raw_payload)

      # With gzip: false -> raises UnsupportedError
      dec_plain = Querious::Flight::H2Grpc::GrpcMessageDecoder.new(gzip: false)
      dec_plain.push(framed)
      expect_raises(Querious::UnsupportedError, /gzip/) do
        dec_plain.each_message { |_m| }
      end
    end

    it "handles tonic/h2-style PRIORITY, PADDED, CONTINUATION, Huffman, dynamic table, and Handshake over live TCP" do
      with_checked_pool do |pool|
        ctx = Fiber::ExecutionContext::Parallel.new("flight-h2-interop", maximum: 2)
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
        service = Querious::Flight::QueriousFlightService.new(session)
        server = Querious::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: pool, exec_ctx: ctx)
        server.start

        socket = TCPSocket.new("127.0.0.1", server.port)
        begin
          client_hpack = Querious::Flight::H2Grpc::Hpack::Decoder.new

          socket.write(Querious::Flight::H2Grpc::PREFACE)
          Querious::Flight::H2Grpc.write_settings(socket)

          # Send a standalone PRIORITY frame (should be ignored cleanly)
          Querious::Flight::H2Grpc.write_frame(
            socket,
            Querious::Flight::H2Grpc::FRAME_PRIORITY,
            0_u8,
            1_u32,
            Bytes[0_u8, 0_u8, 0_u8, 0_u8, 16_u8]
          )

          # Stream 1: Handshake using PRIORITY + PADDED HEADERS split into CONTINUATION with Huffman-encoded :path
          hs_path_huff = Querious::Flight::H2Grpc::Hpack::Huffman.encode(Querious::Flight::PATH_HANDSHAKE)
          block1 = IO::Memory.new
          block1.write_byte(0x83_u8) # :method POST (static 3)
          block1.write_byte(0x86_u8) # :scheme http (static 6)
          block1.write_byte(0x44_u8) # Literal with Incremental Indexing, name idx 4 (:path)
          block1.write_byte(0x80_u8 | hs_path_huff.size.to_u8)
          block1.write(hs_path_huff)
          b1_bytes = block1.to_slice
          split = b1_bytes.size // 2

          # HEADERS frame with PADDED (2 bytes) + PRIORITY (5 bytes) + END_STREAM, without END_HEADERS
          hdr1_payload = IO::Memory.new
          hdr1_payload.write_byte(2_u8)                              # pad length
          hdr1_payload.write(Bytes[0_u8, 0_u8, 0_u8, 0_u8, 0x10_u8]) # priority
          hdr1_payload.write(b1_bytes[0, split])
          hdr1_payload.write(Bytes[0_u8, 0_u8]) # padding
          Querious::Flight::H2Grpc.write_frame(
            socket,
            Querious::Flight::H2Grpc::FRAME_HEADERS,
            Querious::Flight::H2Grpc::FLAG_PADDED | Querious::Flight::H2Grpc::FLAG_PRIORITY | Querious::Flight::H2Grpc::FLAG_END_STREAM,
            1_u32,
            hdr1_payload.to_slice
          )
          # CONTINUATION frame carrying remainder + END_HEADERS
          Querious::Flight::H2Grpc.write_frame(
            socket,
            Querious::Flight::H2Grpc::FRAME_CONTINUATION,
            Querious::Flight::H2Grpc::FLAG_END_HEADERS,
            1_u32,
            b1_bytes[split..]
          )

          # Read until stream 1 ends; expect empty body + grpc-status: 0
          s1_status = ""
          s1_data_bytes = 0
          loop do
            frame = Querious::Flight::H2Grpc.read_frame(socket).not_nil!
            case frame.type
            when Querious::Flight::H2Grpc::FRAME_SETTINGS
              Querious::Flight::H2Grpc.write_settings_ack(socket) unless frame.ack?
            when Querious::Flight::H2Grpc::FRAME_HEADERS
              next unless frame.stream_id == 1_u32
              hdrs = client_hpack.decode(Querious::Flight::H2Grpc.strip_headers_payload(frame))
              if st = hdrs["grpc-status"]?
                s1_status = st
              end
              break if frame.end_stream?
            when Querious::Flight::H2Grpc::FRAME_DATA
              s1_data_bytes += frame.payload.size if frame.stream_id == 1_u32
              break if frame.stream_id == 1_u32 && frame.end_stream?
            end
          end
          s1_status.should eq("0")
          s1_data_bytes.should eq(0)

          # Stream 3: DoAction ("health") with Huffman headers, PADDED DATA, and gzip-compressed gRPC body
          action_path_huff = Querious::Flight::H2Grpc::Hpack::Huffman.encode(Querious::Flight::PATH_DO_ACTION)
          block3 = IO::Memory.new
          block3.write_byte(0x83_u8) # :method POST
          block3.write_byte(0x86_u8) # :scheme http
          block3.write_byte(0x44_u8) # :path -> inserted at dynamic idx 62
          block3.write_byte(0x80_u8 | action_path_huff.size.to_u8)
          block3.write(action_path_huff)
          # grpc-encoding: gzip (literal without indexing)
          block3.write_byte(0x00_u8)
          enc_name = "grpc-encoding".to_slice
          block3.write_byte(enc_name.size.to_u8)
          block3.write(enc_name)
          enc_val = Querious::Flight::H2Grpc::Hpack::Huffman.encode("gzip")
          block3.write_byte(0x80_u8 | enc_val.size.to_u8)
          block3.write(enc_val)
          Querious::Flight::H2Grpc.write_frame(
            socket,
            Querious::Flight::H2Grpc::FRAME_HEADERS,
            Querious::Flight::H2Grpc::FLAG_END_HEADERS,
            3_u32,
            block3.to_slice
          )

          # Gzip-compress Action("health") proto and wrap in PADDED DATA frame
          action_proto = Querious::Flight::Action.new("health").to_proto
          gz_io = IO::Memory.new
          Compress::Gzip::Writer.open(gz_io) { |gz| gz.write(action_proto) }
          gz_body = gz_io.to_slice

          data_payload = IO::Memory.new
          data_payload.write_byte(3_u8) # pad_len = 3
          data_payload.write_byte(1_u8) # grpc compressed = 1
          data_payload.write_bytes(gz_body.size.to_u32, IO::ByteFormat::BigEndian)
          data_payload.write(gz_body)
          data_payload.write(Bytes[0_u8, 0_u8, 0_u8])
          Querious::Flight::H2Grpc.write_frame(
            socket,
            Querious::Flight::H2Grpc::FRAME_DATA,
            Querious::Flight::H2Grpc::FLAG_PADDED | Querious::Flight::H2Grpc::FLAG_END_STREAM,
            3_u32,
            data_payload.to_slice
          )

          # Read stream 3 response
          dec3 = Querious::Flight::H2Grpc::GrpcMessageDecoder.new
          s3_msgs = [] of Bytes
          s3_status = ""
          loop do
            frame = Querious::Flight::H2Grpc.read_frame(socket).not_nil!
            case frame.type
            when Querious::Flight::H2Grpc::FRAME_HEADERS
              next unless frame.stream_id == 3_u32
              hdrs = client_hpack.decode(Querious::Flight::H2Grpc.strip_headers_payload(frame))
              if st = hdrs["grpc-status"]?
                s3_status = st
              end
              break if frame.end_stream?
            when Querious::Flight::H2Grpc::FRAME_DATA
              next unless frame.stream_id == 3_u32
              dec3.push(Querious::Flight::H2Grpc.strip_data_payload(frame))
              dec3.each_message { |m| s3_msgs << m }
              break if frame.end_stream?
            end
          end
          s3_status.should eq("0")
          s3_msgs.size.should eq(1)
          String.new(Querious::Flight::ActionResult.from_proto(s3_msgs[0]).body).should eq("ok")

          # Stream 5: Reuse dynamic table index 62 (PATH_DO_ACTION) from stream 3!
          block5 = IO::Memory.new
          block5.write_byte(0x83_u8)         # :method POST
          block5.write_byte(0x86_u8)         # :scheme http
          block5.write_byte(0x80_u8 | 62_u8) # Indexed dynamic entry 62 (:path = DoAction)
          Querious::Flight::H2Grpc.write_frame(
            socket,
            Querious::Flight::H2Grpc::FRAME_HEADERS,
            Querious::Flight::H2Grpc::FLAG_END_HEADERS,
            5_u32,
            block5.to_slice
          )
          Querious::Flight::H2Grpc.write_grpc_message(socket, 5_u32, action_proto, end_stream: true)

          dec5 = Querious::Flight::H2Grpc::GrpcMessageDecoder.new
          s5_msgs = [] of Bytes
          s5_status = ""
          loop do
            frame = Querious::Flight::H2Grpc.read_frame(socket).not_nil!
            case frame.type
            when Querious::Flight::H2Grpc::FRAME_HEADERS
              next unless frame.stream_id == 5_u32
              hdrs = client_hpack.decode(Querious::Flight::H2Grpc.strip_headers_payload(frame))
              if st = hdrs["grpc-status"]?
                s5_status = st
              end
              break if frame.end_stream?
            when Querious::Flight::H2Grpc::FRAME_DATA
              next unless frame.stream_id == 5_u32
              dec5.push(Querious::Flight::H2Grpc.strip_data_payload(frame))
              dec5.each_message { |m| s5_msgs << m }
              break if frame.end_stream?
            end
          end
          s5_status.should eq("0")
          s5_msgs.size.should eq(1)
          String.new(Querious::Flight::ActionResult.from_proto(s5_msgs[0]).body).should eq("ok")
        ensure
          socket.close rescue nil
          server.stop
        end
      end
    end
  end

  describe "Production Hardening, Flow Control, Zstd, TLS/mTLS, Multiplexing, Pooling, & Auth" do
    it "prevents UInt32->Int32 negative length overflow and enforces max_message_bytes and max_decompressed_bytes for gzip & zstd" do
      # High-bit length (0x8000_0001_u32 = -2147483647 if cast to Int32!) must be rejected
      malicious = Bytes[0_u8, 0x80_u8, 0x00_u8, 0x00_u8, 0x01_u8, 0xAA_u8]
      dec = Querious::Flight::H2Grpc::GrpcMessageDecoder.new(max_message_bytes: 1024)
      dec.push(malicious)
      expect_raises(Querious::Error, /max_message_bytes/) do
        dec.each_message { |_| }
      end

      # Zstd round-trip and decompression bomb limit
      big_payload = ("A" * 16_384).to_slice
      zstd_bytes = Querious::Flight::H2Grpc::Zstd.compress(big_payload)
      zstd_bytes.size.should be < 512

      framed_zstd = Querious::Flight::H2Grpc.encode_grpc_message(big_payload, compression: "zstd")
      zdec = Querious::Flight::H2Grpc::GrpcMessageDecoder.new(encoding: "zstd", max_decompressed_bytes: 32_768)
      zdec.push(framed_zstd)
      out = [] of Bytes
      zdec.each_message { |m| out << m }
      out.size.should eq(1)
      out[0].should eq(big_payload)

      # Exceeding max_decompressed_bytes rejects both zstd and gzip bombs
      zdec_small = Querious::Flight::H2Grpc::GrpcMessageDecoder.new(encoding: "zstd", max_decompressed_bytes: 1024)
      zdec_small.push(framed_zstd)
      expect_raises(Querious::Error, /max_decompressed_bytes/) do
        zdec_small.each_message { |_| }
      end

      framed_gzip = Querious::Flight::H2Grpc.encode_grpc_message(big_payload, compression: "gzip")
      gdec_small = Querious::Flight::H2Grpc::GrpcMessageDecoder.new(gzip: true, max_decompressed_bytes: 1024)
      gdec_small.push(framed_gzip)
      expect_raises(Querious::Error, /max_decompressed_bytes/) do
        gdec_small.each_message { |_| }
      end

      # Oversized HTTP/2 frame header rejected before allocation
      oversized_hdr = Bytes[0x01_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x01_u8]
      expect_raises(Querious::Flight::H2Grpc::FrameSizeError) do
        Querious::Flight::H2Grpc.read_frame(IO::Memory.new(oversized_hdr), max_frame_size: 16_384)
      end
    end

    it "enforces RFC 7540 connection & per-stream send windows, sends initial conn WINDOW_UPDATE, and honors SETTINGS_MAX_CONCURRENT_STREAMS" do
      with_checked_pool do |pool|
        ctx = Fiber::ExecutionContext::Parallel.new("flight-fc-spec", maximum: 2)
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
        service = Querious::Flight::QueriousFlightService.new(session)
        # Return a 4 KiB payload to force multiple chunks under a tiny 512-byte peer window
        payload_str = "x" * 4096
        service.register_action("big") { |_| [Querious::Flight::ActionResult.new(payload_str.to_slice)] }

        server = Querious::Flight::FlightServer.new(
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
          socket.write(Querious::Flight::H2Grpc::PREFACE)
          # Advertise tiny 512-byte initial stream window!
          Querious::Flight::H2Grpc.write_settings(socket, initial_window: 512_u32, max_frame_size: 16_384_u32)

          # Read server initial SETTINGS and initial stream-0 WINDOW_UPDATE
          saw_settings = false
          saw_conn_wu = false
          2.times do
            f = Querious::Flight::H2Grpc.read_frame(socket).not_nil!
            if f.type == Querious::Flight::H2Grpc::FRAME_SETTINGS && !f.ack?
              saw_settings = true
              Querious::Flight::H2Grpc.write_settings_ack(socket)
            elsif f.type == Querious::Flight::H2Grpc::FRAME_WINDOW_UPDATE && f.stream_id == 0_u32
              saw_conn_wu = true
              Querious::Flight::H2Grpc.parse_window_update(f.payload).should be > 65_535_u32
            end
          end
          saw_settings.should be_true
          saw_conn_wu.should be_true

          # Send DoAction("big") on stream 1
          hdrs = Querious::Flight::H2Grpc::Hpack.encode_headers([
            {":method", "POST"},
            {":scheme", "http"},
            {":path", Querious::Flight::PATH_DO_ACTION},
            {"content-type", "application/grpc"},
          ])
          Querious::Flight::H2Grpc.write_frame(socket, Querious::Flight::H2Grpc::FRAME_HEADERS, Querious::Flight::H2Grpc::FLAG_END_HEADERS, 1_u32, hdrs)
          Querious::Flight::H2Grpc.write_grpc_message(socket, 1_u32, Querious::Flight::Action.new("big").to_proto, end_stream: true)

          # Receive DATA frames respecting the 512-byte window: server must NOT send > 512 bytes before WINDOW_UPDATE
          dec = Querious::Flight::H2Grpc::GrpcMessageDecoder.new
          msgs = [] of Bytes
          data_frames = 0
          loop do
            f = Querious::Flight::H2Grpc.read_frame(socket).not_nil!
            case f.type
            when Querious::Flight::H2Grpc::FRAME_DATA
              next unless f.stream_id == 1_u32
              f.payload.size.should be <= 512
              data_frames += 1
              dec.push(f.payload)
              dec.each_message { |m| msgs << m }
              # Replenish both stream and connection window so server resumes sending!
              Querious::Flight::H2Grpc.write_window_update(socket, 0_u32, f.payload.size.to_u32)
              Querious::Flight::H2Grpc.write_window_update(socket, 1_u32, f.payload.size.to_u32)
            when Querious::Flight::H2Grpc::FRAME_HEADERS
              break if f.stream_id == 1_u32 && f.end_stream?
            end
          end
          data_frames.should be >= 8
          msgs.size.should eq(1)
          String.new(Querious::Flight::ActionResult.from_proto(msgs[0]).body).should eq(payload_str)

          # Verify max_concurrent_streams = 1 rejects a 2nd concurrent open stream with RST_STREAM(REFUSED_STREAM)
          Querious::Flight::H2Grpc.write_frame(socket, Querious::Flight::H2Grpc::FRAME_HEADERS, Querious::Flight::H2Grpc::FLAG_END_HEADERS, 3_u32, hdrs)
          Querious::Flight::H2Grpc.write_frame(socket, Querious::Flight::H2Grpc::FRAME_HEADERS, Querious::Flight::H2Grpc::FLAG_END_HEADERS, 5_u32, hdrs)

          rst_code : UInt32? = nil
          5.times do
            f = Querious::Flight::H2Grpc.read_frame(socket).not_nil!
            if f.type == Querious::Flight::H2Grpc::FRAME_RST_STREAM && f.stream_id == 5_u32
              rst_code = Querious::Flight::H2Grpc.parse_rst_stream(f.payload)
              break
            end
          end
          rst_code.should eq(Querious::Flight::H2Grpc::ERR_REFUSED_STREAM)
        ensure
          socket.close rescue nil
          server.stop
        end
      end
    end

    it "supports end-to-end zstd compression, concurrent multiplexed RPCs without head-of-line blocking, and streaming DoGet early close" do
      with_checked_pool do |pool|
        ctx = Fiber::ExecutionContext::Parallel.new("flight-mux-spec", maximum: 4)
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("v", Querious::Columnar::DataType.int64, nullable: false),
        ])
        batches_in = (0...10).map do |i|
          Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Int64Array.from_values([i.to_i64, (i + 100).to_i64], pool: pool),
          ] of Querious::Columnar::ColumnArray)
        end
        tbl = session.register_batches("nums", schema, batches_in)

        service = Querious::Flight::QueriousFlightService.new(session)
        slow_gate = Channel(Nil).new(1)
        service.register_action("slow") do |_|
          slow_gate.receive?
          [Querious::Flight::ActionResult.new("slow_done".to_slice)]
        end
        service.register_action("fast") do |_|
          [Querious::Flight::ActionResult.new("fast_done".to_slice)]
        end

        server = Querious::Flight::FlightServer.new(
          service,
          host: "127.0.0.1",
          port: 0,
          pool: pool,
          exec_ctx: ctx,
          compression: "zstd",
        )
        server.start

        client = Querious::Flight::FlightClient.connect("127.0.0.1", server.port, compression: "zstd")
        begin
          # Launch slow RPC on stream 1; verify fast RPC on stream 3 completes BEFORE slow RPC!
          slow_res_ch = Channel(String).new(1)
          spawn do
            res = client.do_action(Querious::Flight::Action.new("slow"))
            slow_res_ch.send(String.new(res[0].body))
          end

          Fiber.yield
          fast_res = client.do_action(Querious::Flight::Action.new("fast"))
          String.new(fast_res[0].body).should eq("fast_done")

          # Now unblock slow RPC and verify it completes cleanly
          slow_gate.send(nil)
          slow_res_ch.receive.should eq("slow_done")

          # Streaming DoGet: read 1 batch and close early (sends RST_STREAM), then verify connection stays healthy
          stream = client.do_get(Querious::Flight::Ticket.new("table:nums"), pool)
          first = stream.next_message.as(Querious::Columnar::RecordBatch)
          first.row_count.should eq(2)
          first.release
          stream.close

          # Connection must still work cleanly after early stream cancellation!
          health = client.do_action(Querious::Flight::Action.new("health"))
          String.new(health[0].body).should eq("ok")
        ensure
          slow_gate.close rescue nil
          client.close
          server.stop
          tbl.release
        end
      end
    end

    it "supports TLS and mTLS (mutual TLS with ALPN h2), AuthContext interceptors, idle timeout, and FlightClientPool reconnect" do
      with_checked_pool do |pool|
        tmp_dir = File.tempname("querious_mtls")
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
          # Generate ephemeral CA, server cert, and client cert for mTLS
          Process.run("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", ca_key, "-out", ca_crt, "-days", "1", "-subj", "/CN=QueriousTestCA"], error: Process::Redirect::Close).success?.should be_true
          Process.run("openssl", ["req", "-newkey", "rsa:2048", "-nodes", "-keyout", srv_key, "-out", srv_csr, "-subj", "/CN=127.0.0.1"], error: Process::Redirect::Close).success?.should be_true
          Process.run("openssl", ["x509", "-req", "-in", srv_csr, "-CA", ca_crt, "-CAkey", ca_key, "-CAcreateserial", "-out", srv_crt, "-days", "1", "-extfile", ext_file], error: Process::Redirect::Close).success?.should be_true
          Process.run("openssl", ["req", "-newkey", "rsa:2048", "-nodes", "-keyout", cli_key, "-out", cli_csr, "-subj", "/CN=QueriousClient"], error: Process::Redirect::Close).success?.should be_true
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
          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
          service = Querious::Flight::QueriousFlightService.new(session)
          service.register_action("whoami") do |_|
            auth = Querious::Flight::AuthContext.current
            tenant = Querious::Flight::RequestContext.current.try(&.tenant_id) || "none"
            [Querious::Flight::ActionResult.new("#{auth.try(&.principal)}:#{tenant}".to_slice)]
          end

          auth_ctx_cb = ->(hdrs : Hash(String, String)) : Querious::Flight::AuthContext? do
            if hdrs["authorization"]? == "Bearer secret-tok"
              Querious::Flight::AuthContext.new("svc-ingester", tenant_id: hdrs["x-tenant-id"]? || "acme")
            else
              nil
            end
          end

          server = Querious::Flight::FlightServer.new(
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

          client_pool = Querious::Flight::FlightClientPool.new(
            max_per_endpoint: 4,
            idle_timeout: 5.seconds,
            tls_context: cli_tls,
            auth_token: "secret-tok",
            headers: {"x-tenant-id" => "tenant-42"},
          )
          begin
            # Authenticated mTLS call via FlightClientPool
            who = client_pool.with_client("127.0.0.1", server.port) do |c|
              String.new(c.do_action(Querious::Flight::Action.new("whoami"))[0].body)
            end
            who.should eq("svc-ingester:tenant-42")
            client_pool.idle_count("127.0.0.1", server.port).should eq(1)

            # Reuse pooled connection
            who2 = client_pool.with_client("127.0.0.1", server.port) do |c|
              String.new(c.do_action(Querious::Flight::Action.new("whoami"), headers: {"x-tenant-id" => "tenant-99"})[0].body)
            end
            who2.should eq("svc-ingester:tenant-99")

            # Wait past server idle_timeout -> server closes idle connection -> pool transparently reconnects!
            sleep 120.milliseconds
            who3 = client_pool.with_client("127.0.0.1", server.port) do |c|
              String.new(c.do_action(Querious::Flight::Action.new("whoami"))[0].body)
            end
            who3.should eq("svc-ingester:tenant-42")

            # Unauthenticated client gets grpc-status=16
            bad_client = Querious::Flight::FlightClient.connect("127.0.0.1", server.port, tls_context: cli_tls, auth_token: "wrong")
            begin
              expect_raises(Querious::Error, /grpc-status=16/) do
                bad_client.do_action(Querious::Flight::Action.new("whoami"))
              end
            ensure
              bad_client.close
            end
          ensure
            client_pool.close
            server.stop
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
          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: server_pool, execution_context: ctx))

          schema = Querious::Columnar::Schema.new([
            Querious::Columnar::Field.new("k", Querious::Columnar::DataType.int64, nullable: false),
            Querious::Columnar::Field.new("v", Querious::Columnar::DataType.int64, nullable: false),
          ])
          keys = Array(Int64).new(16) { |i| i.to_i64 }
          vals = Array(Int64).new(16) { |i| (i * 100).to_i64 }
          batch = Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Int64Array.from_values(keys, pool: server_pool),
            Querious::Columnar::Int64Array.from_values(vals, pool: server_pool),
          ] of Querious::Columnar::ColumnArray)
          tbl = session.register_batches("items", schema, [batch])

          service = Querious::Flight::QueriousFlightService.new(session)
          server = Querious::Flight::FlightServer.new(
            service,
            host: "127.0.0.1",
            port: 0,
            pool: server_pool,
            exec_ctx: ctx,
            max_concurrent_streams: 128_u32,
          )
          server.start

          mux_pool = Querious::Flight::FlightClientPool.new(
            max_per_endpoint: 4,
            max_streams_per_conn: 64,
            idle_timeout: 50.milliseconds,
          )
          begin
            # 16 concurrent DoGet RPCs launched simultaneously against a cold pool
            # MUST share 1 single HTTP/2 TCP connection!
            n = 16
            gate = Channel(Nil).new(n)
            release_gate = Channel(Nil).new(n)
            results = Channel({Int32, Int64}).new(n)

            n.times do |i|
              ctx.spawn do
                ticket = Querious::Flight::Ticket.new("sql:SELECT v FROM items WHERE k = #{i}")
                stream = mux_pool.do_get("127.0.0.1", server.port, ticket, client_pool)
                begin
                  gate.send(nil)
                  release_gate.receive
                  batches = stream.collect_batches
                  begin
                    sum = 0_i64
                    batches.each do |b|
                      arr = b["v"].as(Querious::Columnar::Int64Array)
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

            # Wait until all 16 DoGet streams are simultaneously open and in-flight!
            n.times { gate.receive }
            mux_pool.active_stream_count("127.0.0.1", server.port).should eq(16)
            mux_pool.connection_count("127.0.0.1", server.port).should eq(1)
            server.total_connections.should eq(1_i64)

            # Release all 16 streams to drain & close
            n.times { release_gate.send(nil) }
            got = {} of Int32 => Int64
            n.times do
              idx, val = results.receive
              got[idx] = val
            end

            n.times do |i|
              got[i].should eq((i * 100).to_i64)
            end

            # All 16 streams completed over that 1 single TCP connection!
            server.total_connections.should eq(1_i64)
            mux_pool.active_stream_count("127.0.0.1", server.port).should eq(0)
            mux_pool.connection_count("127.0.0.1", server.port).should eq(1)
            mux_pool.idle_count("127.0.0.1", server.port).should eq(1)

            # Idle eviction closes the connection once idle_timeout expires
            sleep 70.milliseconds
            mux_pool.evict_idle.should eq(1)
            mux_pool.connection_count("127.0.0.1", server.port).should eq(0)

            # Scale-out check: with max_streams_per_conn: 2, 4 simultaneous streams open 2 connections!
            small_pool = Querious::Flight::FlightClientPool.new(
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
                  st = small_pool.do_get("127.0.0.1", server.port, Querious::Flight::Ticket.new("sql:SELECT v FROM items WHERE k = #{i}"), client_pool)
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
            tbl.release
          end
        end
      end
    end

    it "applies per-stream backpressure without deadlocking sibling multiplexed streams or large messages" do
      with_checked_pool do |server_pool|
        with_checked_pool do |client_pool|
          ctx = Fiber::ExecutionContext::Parallel.new("flight-rg3-mux-bp", maximum: 4)
          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: server_pool, execution_context: ctx))

          schema = Querious::Columnar::Schema.new([
            Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
            Querious::Columnar::Field.new("payload", Querious::Columnar::DataType.utf8_view, nullable: false),
          ])
          # 48 batches (~3.5 KiB each) -> well above an 8 KiB per-stream window & tiny channel capacity
          pad = "x" * 256
          batches_in = (0...48).map do |b_idx|
            ids = Array(Int64).new(12) { |r| (b_idx * 12 + r).to_i64 }
            strs = Array(String).new(12) { |r| "#{b_idx}-#{r}-#{pad}" }
            Querious::Columnar::RecordBatch.new(schema, [
              Querious::Columnar::Int64Array.from_values(ids, pool: server_pool),
              Querious::Columnar::Utf8ViewArray.from_values(strs, pool: server_pool),
            ] of Querious::Columnar::ColumnArray)
          end
          tbl = session.register_batches("big_stream", schema, batches_in)

          service = Querious::Flight::QueriousFlightService.new(session)
          # Also register a single large (> initial_window) action payload
          large_payload = "Z" * 24_576
          service.register_action("large_msg") { |_| [Querious::Flight::ActionResult.new(large_payload.to_slice)] }

          server = Querious::Flight::FlightServer.new(
            service,
            host: "127.0.0.1",
            port: 0,
            pool: server_pool,
            exec_ctx: ctx,
            max_concurrent_streams: 64_u32,
          )
          server.start

          # Tiny 8 KiB per-stream initial_window so paused stream hits RFC 7540 per-stream backpressure
          client = Querious::Flight::FlightClient.connect(
            "127.0.0.1",
            server.port,
            initial_window: 8_192_u32,
            stream_channel_capacity: 2,
          )
          begin
            # 1. Open slow/paused DoGet stream on big_stream; do NOT drain it yet!
            paused_stream = client.do_get(Querious::Flight::Ticket.new("table:big_stream"), client_pool)
            begin
              # Give server time to fill paused_stream's 8 KiB window and pause on per-stream flow control
              sleep 40.milliseconds

              # 2. Sibling RPCs on the EXACT SAME TCP connection must complete immediately without deadlock!
              5.times do
                health = client.do_action(Querious::Flight::Action.new("health"))
                String.new(health[0].body).should eq("ok")
              end

              # 3. Single gRPC message > initial_window (24 KiB > 8 KiB) must also succeed without deadlock!
              big_res = client.do_action(Querious::Flight::Action.new("large_msg"))
              String.new(big_res[0].body).should eq(large_payload)

              # 4. Now drain the paused stream: per-stream WINDOW_UPDATE resumes server and delivers all 48*12=576 rows!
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
            tbl.release
          end
        end
      end
    end

    it "keeps shared multiplexed FlightClient alive on IO::TimeoutError and enforces single-flight max_per_endpoint on burst reconnects" do
      with_checked_pool do |server_pool|
        with_checked_pool do |client_pool|
          ctx = Fiber::ExecutionContext::Parallel.new("flight-rg3-pool", maximum: 4)
          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: server_pool, execution_context: ctx))
          service = Querious::Flight::QueriousFlightService.new(session)

          hang_gate = Channel(Nil).new(1)
          service.register_action("hang") do |_|
            select
            when hang_gate.receive?
            when timeout(500.milliseconds)
            end
            [Querious::Flight::ActionResult.new("late".to_slice)]
          end
          service.register_action("medium") do |_|
            sleep 30.milliseconds
            [Querious::Flight::ActionResult.new("med_ok".to_slice)]
          end

          server = Querious::Flight::FlightServer.new(
            service,
            host: "127.0.0.1",
            port: 0,
            pool: server_pool,
            exec_ctx: ctx,
            max_concurrent_streams: 128_u32,
          )
          server.start

          pool = Querious::Flight::FlightClientPool.new(
            max_per_endpoint: 2,
            max_streams_per_conn: 64,
            read_timeout: 80.milliseconds,
            idle_timeout: 10.seconds,
          )
          begin
            # Establish 1 pooled connection
            ok1 = pool.with_client("127.0.0.1", server.port) do |c|
              String.new(c.do_action(Querious::Flight::Action.new("health"))[0].body)
            end
            ok1.should eq("ok")
            server.total_connections.should eq(1_i64)

            # Run a timing-out RPC concurrently with a healthy RPC on the SAME pooled connection
            med_ch = Channel(String | Exception).new(1)
            ctx.spawn do
              begin
                res = pool.with_client("127.0.0.1", server.port) do |c|
                  String.new(c.do_action(Querious::Flight::Action.new("medium"))[0].body)
                end
                med_ch.send(res)
              rescue ex
                med_ch.send(ex)
              end
            end

            expect_raises(IO::TimeoutError) do
              pool.with_client("127.0.0.1", server.port) do |c|
                c.do_action(Querious::Flight::Action.new("hang"))
              end
            end

            # Sibling healthy RPC succeeded and shared FlightClient was NOT evicted/closed!
            med_ch.receive.should eq("med_ok")
            pool.connection_count("127.0.0.1", server.port).should eq(1)
            server.total_connections.should eq(1_i64)
            pool.active_stream_count("127.0.0.1", server.port).should eq(0)

            # Subsequent RPC reuses that exact same connection
            ok2 = pool.with_client("127.0.0.1", server.port) do |c|
              String.new(c.do_action(Querious::Flight::Action.new("health"))[0].body)
            end
            ok2.should eq("ok")
            server.total_connections.should eq(1_i64)
          ensure
            hang_gate.close rescue nil
            pool.close
            server.stop
          end

          # Burst reconnect test: server closes idle socket -> 32 concurrent retries must single-flight dial (NOT 32 sockets!)
          short_idle_server = Querious::Flight::FlightServer.new(
            service,
            host: "127.0.0.1",
            port: 0,
            pool: server_pool,
            exec_ctx: ctx,
            idle_timeout: 50.milliseconds,
            max_concurrent_streams: 128_u32,
          )
          short_idle_server.start

          burst_pool = Querious::Flight::FlightClientPool.new(
            max_per_endpoint: 2,
            max_streams_per_conn: 64,
            idle_timeout: 10.seconds,
          )
          begin
            # Warm 1 connection
            burst_pool.with_client("127.0.0.1", short_idle_server.port) do |c|
              String.new(c.do_action(Querious::Flight::Action.new("health"))[0].body).should eq("ok")
            end
            short_idle_server.total_connections.should eq(1_i64)

            # Wait for server to close idle connection
            sleep 90.milliseconds

            # Burst 32 concurrent RPCs hitting the stale connection -> reconnect single-flight must stay <= max_per_endpoint!
            n = 32
            done = Channel(String | Exception).new(n)
            n.times do
              ctx.spawn do
                begin
                  res = burst_pool.with_client("127.0.0.1", short_idle_server.port) do |c|
                    String.new(c.do_action(Querious::Flight::Action.new("health"))[0].body)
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
          end
        end
      end
    end

    it "raises Error instead of returning silent EndOfStream when a DoGet stream closes without a StreamTrailer" do
      with_checked_pool do |pool|
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("v", Querious::Columnar::DataType.int64, nullable: false),
        ])
        batch = Querious::Columnar::RecordBatch.new(schema, [
          Querious::Columnar::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        ] of Querious::Columnar::ColumnArray)
        schema_fd = Querious::Flight::FlightData.new(data_header: Querious::Flight::WireCodec.encode_schema(schema)).to_proto
        batch_fd = Querious::Flight::FlightData.new(data_body: Querious::Flight::WireCodec.encode_batch(batch, pool)).to_proto
        batch.release

        tcp_server = TCPServer.new("127.0.0.1", 0)
        port = tcp_server.local_address.port
        srv_done = Channel(Nil).new(1)

        spawn do
          begin
            if sock = tcp_server.accept?
              begin
                preface = Bytes.new(Querious::Flight::H2Grpc::PREFACE.size)
                sock.read_fully(preface)
                Querious::Flight::H2Grpc.write_settings(sock)

                # Wait for stream 1 request END_STREAM
                loop do
                  f = Querious::Flight::H2Grpc.read_frame(sock)
                  break unless f
                  if f.type == Querious::Flight::H2Grpc::FRAME_SETTINGS && !f.ack?
                    Querious::Flight::H2Grpc.write_settings_ack(sock)
                  elsif f.stream_id == 1_u32 && f.end_stream?
                    # Send response HEADERS WITHOUT grpc-status
                    hdrs = Querious::Flight::H2Grpc::Hpack.encode_headers([
                      {":status", "200"},
                      {"content-type", "application/grpc"},
                    ])
                    Querious::Flight::H2Grpc.write_frame(sock, Querious::Flight::H2Grpc::FRAME_HEADERS, Querious::Flight::H2Grpc::FLAG_END_HEADERS, 1_u32, hdrs)
                    # Send schema FlightData
                    Querious::Flight::H2Grpc.write_grpc_message(sock, 1_u32, schema_fd, end_stream: false)
                    # Send 1 batch FlightData WITH END_STREAM and NO grpc-status trailer!
                    Querious::Flight::H2Grpc.write_grpc_message(sock, 1_u32, batch_fd, end_stream: true)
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

        client = Querious::Flight::FlightClient.connect("127.0.0.1", port)
        begin
          stream = client.do_get(Querious::Flight::Ticket.new("sql:SELECT 1"), pool)
          begin
            msg1 = stream.next_message.as(Querious::Columnar::RecordBatch)
            msg1.row_count.should eq(2)
            msg1.release

            # Next message MUST raise instead of silently returning EndOfStream!
            expect_raises(Querious::Error, /closed unexpectedly without trailer/) do
              stream.next_message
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

    it "emits standard Apache Arrow IPC v5 Flatbuffers for FlightInfo.schema and FlightData (with QIPC/spill fallback)" do
      with_checked_pool do |pool|
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8_view, nullable: true),
          Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, nil), nullable: false),
        ])

        # 1. WireCodec.encode_schema emits encapsulated Arrow IPC v5 (0xFFFFFFFF + aligned len + Flatbuffer Message)
        enc_schema = Querious::Flight::WireCodec.encode_schema(schema)
        IO::ByteFormat::LittleEndian.decode(UInt32, enc_schema[0, 4]).should eq(0xFFFFFFFF_u32)
        meta_len = IO::ByteFormat::LittleEndian.decode(Int32, enc_schema[4, 4])
        (meta_len % 8).should eq(0)
        enc_schema.size.should eq(8 + meta_len)
        Querious::Flight::WireCodec.decode_schema(enc_schema).should eq(schema)

        # 2. WireCodec.encode_flight_schema_header emits raw Flatbuffer Message(Schema) (no continuation, no len prefix)
        raw_schema_hdr = Querious::Flight::WireCodec.encode_flight_schema_header(schema)
        IO::ByteFormat::LittleEndian.decode(UInt32, raw_schema_hdr[0, 4]).should_not eq(0xFFFFFFFF_u32)
        Querious::ArrowIpc.message_header_type(raw_schema_hdr).should eq(Querious::ArrowIpc::MESSAGE_HEADER_SCHEMA)
        Querious::Flight::WireCodec.decode_schema(raw_schema_hdr).should eq(schema)

        # 3. WireCodec.decode_schema preserves backward compatibility with legacy QIPC payloads
        legacy_io = IO::Memory.new
        Querious::IOFormat::IpcCodec.write_schema(legacy_io, schema)
        legacy_bytes = legacy_io.to_slice
        IO::ByteFormat::LittleEndian.decode(UInt32, legacy_bytes[0, 4]).should eq(0x5149_5043_u32)
        Querious::Flight::WireCodec.decode_schema(legacy_bytes).should eq(schema)

        # 4. WireCodec.encode_flight_batch / decode_flight_batch emit & decode standard Arrow IPC RecordBatch parts
        batch = Querious::Columnar::RecordBatch.new(schema, [
          Querious::Columnar::Int64Array.from_values([10_i64, 20_i64], pool: pool).as(Querious::Columnar::ColumnArray),
          Querious::Columnar::Utf8ViewArray.from_nullable(["alpha", nil], pool: pool).as(Querious::Columnar::ColumnArray),
          Querious::Columnar::Int64Array.from_values([100_i64, 200_i64], pool: pool, data_type: Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, nil)).as(Querious::Columnar::ColumnArray),
        ])
        begin
          rb_hdr, rb_body = Querious::Flight::WireCodec.encode_flight_batch(batch, pool)
          IO::ByteFormat::LittleEndian.decode(UInt32, rb_hdr[0, 4]).should_not eq(0xFFFFFFFF_u32)
          Querious::ArrowIpc.message_header_type(rb_hdr).should eq(Querious::ArrowIpc::MESSAGE_HEADER_RECORD_BATCH)
          (rb_body.size % 8).should eq(0)

          dec_arrow = Querious::Flight::WireCodec.decode_flight_batch(rb_hdr, rb_body, schema, pool)
          begin
            dec_arrow[0].as(Querious::Columnar::Int64Array).to_a.should eq([10_i64, 20_i64])
            dec_arrow[1].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["alpha", nil])
            dec_arrow[2].as(Querious::Columnar::Int64Array).to_a.should eq([100_i64, 200_i64])
          ensure
            dec_arrow.release
          end

          # Legacy ColumnarSpillCodec fallback when header is empty
          legacy_body = Querious::Flight::WireCodec.encode_batch(batch, pool)
          dec_legacy = Querious::Flight::WireCodec.decode_flight_batch(Bytes.empty, legacy_body, schema, pool)
          begin
            dec_legacy[0].as(Querious::Columnar::Int64Array).to_a.should eq([10_i64, 20_i64])
            dec_legacy[1].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["alpha", nil])
          ensure
            dec_legacy.release
          end
        ensure
          batch.release
        end
      end
    end

    it "fast-fails FlightClientPool dials during dial_failure_backoff after a connection error" do
      with_checked_pool do |pool|
        # Bind an ephemeral port and immediately close it so connections are refused cleanly.
        probe = TCPServer.new("127.0.0.1", 0)
        dead_port = probe.local_address.port
        probe.close

        fpool = Querious::Flight::FlightClientPool.new(
          read_timeout: 500.milliseconds,
          write_timeout: 500.milliseconds,
          dial_failure_backoff: 2.seconds,
        )
        begin
          ticket = Querious::Flight::Ticket.new("sql:SELECT 1")
          expect_raises(Exception) do
            fpool.do_get("127.0.0.1", dead_port, ticket, pool)
          end

          # Second call within the backoff window must fast-fail immediately via the circuit breaker.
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
      Querious::Flight::H2Grpc::BufferPool.clear
      Querious::Flight::H2Grpc::BufferPool.pooled_count.should eq(0)

      b1 = Querious::Flight::H2Grpc::BufferPool.checkout(256)
      b1.write("flight-frame".to_slice)
      b1.size.should eq(12)
      Querious::Flight::H2Grpc::BufferPool.checkin(b1)
      Querious::Flight::H2Grpc::BufferPool.pooled_count.should eq(1)

      # Reuses the exact same off-GC buffer, cleared
      b2 = Querious::Flight::H2Grpc::BufferPool.checkout(256)
      b2.same?(b1).should be_true
      b2.size.should eq(0)
      Querious::Flight::H2Grpc::BufferPool.checkin(b2)
      Querious::Flight::H2Grpc::BufferPool.pooled_count.should eq(1)

      # Oversized buffer (> 4 MiB MAX_RETAINED_BYTES) is freed instead of retained
      huge = Querious::Flight::H2Grpc::BufferPool.checkout(5 * 1024 * 1024)
      Querious::Flight::H2Grpc::BufferPool.checkin(huge)
      Querious::Flight::H2Grpc::BufferPool.pooled_count.should eq(1)

      # Pool count never exceeds MAX_POOLED
      many = Array(Querious::Flight::H2Grpc::NativeByteBuffer).new(Querious::Flight::H2Grpc::BufferPool::MAX_POOLED + 4) do
        Querious::Flight::H2Grpc::BufferPool.checkout(512)
      end
      many.each { |b| Querious::Flight::H2Grpc::BufferPool.checkin(b) }
      Querious::Flight::H2Grpc::BufferPool.pooled_count.should eq(Querious::Flight::H2Grpc::BufferPool::MAX_POOLED)
    end

    it "is 100% fiber-safe and thread-safe under concurrent gzip/zstd with_decompressed and pooled GrpcMessageDecoder" do
      fiber_count = 10
      iters = 20
      done = Channel(Exception?).new(fiber_count)

      fiber_count.times do |f|
        raw = ("flight-worker-#{f}-payload-" * 500).to_slice
        enc = f.even? ? "zstd" : "gzip"
        framed = Querious::Flight::H2Grpc.encode_grpc_message(raw, compression: enc)
        comp = enc == "zstd" ? Querious::Flight::H2Grpc::Zstd.compress(raw) : Querious::Flight::H2Grpc::Gzip.compress(raw)

        spawn do
          err : Exception? = nil
          begin
            iters.times do |iter|
              if enc == "zstd"
                Querious::Flight::H2Grpc::Zstd.with_decompressed(comp) do |out_bytes|
                  raise "Zstd mismatch in fiber #{f}" unless out_bytes == raw
                end
              else
                Querious::Flight::H2Grpc::Gzip.with_decompressed(comp) do |out_bytes|
                  raise "Gzip mismatch in fiber #{f}" unless out_bytes == raw
                end
              end

              # Also exercise fragmented multi-frame pooled decoding + release
              dec = Querious::Flight::H2Grpc::GrpcMessageDecoder.new(gzip: enc == "gzip", encoding: enc)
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
          schema = Querious::Columnar::Schema.new([
            Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, false),
            Querious::Columnar::Field.new("tag", Querious::Columnar::DataType.utf8_view, false),
          ])
          session = Querious::Session.new(runtime_env: Querious::RuntimeEnv.new(memory_pool: server_pool))
          tables = Array(Querious::MemoryTable).new(4) do |t|
            ids = Array(Int64).new(500) { |i| (t * 1000 + i).to_i64 }
            tags = Array(String).new(500) { |i| "tbl-#{t}-row-#{i}" }
            batch = Querious::Columnar::RecordBatch.new(schema, [
              Querious::Columnar::Int64Array.from_values(ids, pool: server_pool),
              Querious::Columnar::Utf8ViewArray.from_values(tags, pool: server_pool),
            ] of Querious::Columnar::ColumnArray)
            session.register_batches("tbl_#{t}", schema, [batch])
          end

          service = Querious::Flight::QueriousFlightService.new(session)
          server = Querious::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: server_pool, compression: "zstd")
          server.start
          client = Querious::Flight::FlightClient.connect("127.0.0.1", server.port, compression: "zstd")

          begin
            done = Channel(Exception?).new(8)
            8.times do |worker|
              t = worker % 4
              ticket = Querious::Flight::Ticket.new("table:tbl_#{t}".to_slice)
              spawn do
                err : Exception? = nil
                begin
                  5.times do
                    stream = client.do_get(ticket, pool: client_pool)
                    total = 0
                    begin
                      stream.each_batch do |b|
                        begin
                          id_col = b[0].as(Querious::Columnar::Int64Array)
                          tag_col = b[1].as(Querious::Columnar::Utf8ViewArray)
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
            tables.each(&.release)
          end
        end
      end
    end
  end
end
