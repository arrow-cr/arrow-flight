require "./spec_helper"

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
          # 1. ListFlights
          flights = client.list_flights
          flights.size.should eq(1)
          flights[0].descriptor.path.should eq(["sales"])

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
end
