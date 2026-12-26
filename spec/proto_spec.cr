require "./spec_helper"

# Valid encodings of `field` with every wire type but `type`.
private def mistyped(field : Int32, type : UInt8) : Array(Bytes)
  payloads = {0_u8 => Bytes[0x81, 0x01], 1_u8 => Bytes.new(8, 7_u8), 2_u8 => "\u0002\u0008\u0001".to_slice, 5_u8 => Bytes.new(4, 9_u8)}
  payloads.reject(type).map do |wire_type, payload|
    IO::Memory.new.tap do |io|
      tag = (field << 3) | wire_type
      while tag > 127
        io.write_byte((tag & 0x7F | 0x80).to_u8)
        tag >>= 7
      end
      io.write_byte(tag.to_u8)
      io.write(payload)
    end.to_slice
  end
end

# Expects each field of `bytes` to survive the same field with other wire types after it.
private def expect_mistyped_ignored(bytes : Bytes, & : Bytes -> Bytes) : Nil
  reader = Arrow::Flight::Protobuf::SliceReader.new(bytes)
  types = {} of Int32 => UInt8
  reader.each_field do |field, wire_type|
    types[field] = wire_type
    reader.skip(wire_type)
  end
  types.should_not be_empty
  types.each do |field, wire_type|
    mistyped(field, wire_type).each { |extra| (yield bytes + extra).hexstring.should eq(bytes.hexstring) }
  end
end

describe "Arrow::Flight::Protobuf" do
  describe "Writer and Reader wire primitives" do
    it "encodes and decodes varints, multi-byte tags (e.g. 1000), strings, bytes, and nested messages" do
      with_checked_pool do |_pool|
        inner = Arrow::Flight::Protobuf::Writer.new
        inner.write_varint_field(1, 42_i64)
        inner.write_string_field(2, "nested-value")

        writer = Arrow::Flight::Protobuf::Writer.new
        writer.write_varint_field(1, 0_i64) # proto3 omits zero varint
        writer.write_varint_field(2, 127_u64)
        writer.write_varint_field(3, 300_u64)
        writer.write_varint_field(4, 1_000_000_000_000_u64)
        writer.write_string_field(5, "hello arrow flight")
        writer.write_bytes_field(6, Bytes[0xDE, 0xAD, 0xBE, 0xEF])
        writer.write_bytes_field(7, Bytes.empty) # proto3 omits empty bytes
        writer.write_message_field(8, inner.to_slice)
        writer.write_bytes_field(1000, "zero-copy-body".to_slice)

        seen_fields = [] of Int32
        val2 = 0_u64
        val3 = 0_u64
        val4 = 0_u64
        str5 = ""
        bytes6 = Bytes.empty
        nested_num = 0_u64
        nested_str = ""
        body1000 = Bytes.empty

        reader = Arrow::Flight::Protobuf::Reader.new(writer.to_slice)
        reader.each_field do |field_num, wire_type|
          seen_fields << field_num
          case field_num
          when 2
            wire_type.should eq(Arrow::Flight::Protobuf::WIRE_VARINT)
            val2 = reader.read_varint
          when 3
            wire_type.should eq(Arrow::Flight::Protobuf::WIRE_VARINT)
            val3 = reader.read_varint
          when 4
            wire_type.should eq(Arrow::Flight::Protobuf::WIRE_VARINT)
            val4 = reader.read_varint
          when 5
            wire_type.should eq(Arrow::Flight::Protobuf::WIRE_LEN)
            str5 = reader.read_string
          when 6
            wire_type.should eq(Arrow::Flight::Protobuf::WIRE_LEN)
            bytes6 = reader.read_bytes
          when 8
            wire_type.should eq(Arrow::Flight::Protobuf::WIRE_LEN)
            sub = Arrow::Flight::Protobuf::Reader.new(reader.read_bytes)
            sub.each_field do |sfn, swt|
              case sfn
              when 1 then nested_num = sub.read_varint
              when 2 then nested_str = sub.read_string
              else        sub.skip(swt)
              end
            end
          when 1000
            wire_type.should eq(Arrow::Flight::Protobuf::WIRE_LEN)
            body1000 = reader.read_bytes
          else
            reader.skip(wire_type)
          end
        end

        seen_fields.should eq([2, 3, 4, 5, 6, 8, 1000])
        val2.should eq(127_u64)
        val3.should eq(300_u64)
        val4.should eq(1_000_000_000_000_u64)
        str5.should eq("hello arrow flight")
        bytes6.should eq(Bytes[0xDE, 0xAD, 0xBE, 0xEF])
        nested_num.should eq(42_u64)
        nested_str.should eq("nested-value")
        String.new(body1000).should eq("zero-copy-body")
      end
    end

    it "skips unknown varint, length-delimited, fixed64, and fixed32 fields" do
      with_checked_pool do |_pool|
        io = IO::Memory.new
        # Field 1 (varint = 7): tag (1 << 3) | 0 = 0x08
        io.write_byte(0x08_u8)
        io.write_byte(0x07_u8)
        # Field 2 (fixed64): tag (2 << 3) | 1 = 0x11 + 8 bytes
        io.write_byte(0x11_u8)
        io.write(Bytes[1, 2, 3, 4, 5, 6, 7, 8])
        # Field 3 (fixed32): tag (3 << 3) | 5 = 0x1D + 4 bytes
        io.write_byte(0x1D_u8)
        io.write(Bytes[9, 10, 11, 12])
        # Field 4 (len): tag (4 << 3) | 2 = 0x22 + len 3 + "abc"
        io.write_byte(0x22_u8)
        io.write_byte(0x03_u8)
        io.write("abc".to_slice)
        # Field 5 (string): tag (5 << 3) | 2 = 0x2A + len 2 + "ok"
        io.write_byte(0x2A_u8)
        io.write_byte(0x02_u8)
        io.write("ok".to_slice)

        captured = ""
        r = Arrow::Flight::Protobuf::Reader.new(io.to_slice)
        r.each_field do |fn, wt|
          if fn == 5
            captured = r.read_string
          else
            r.skip(wt)
          end
        end
        captured.should eq("ok")
      end
    end
  end

  describe "Arrow Flight.proto message round-trips" do
    it "round-trips FlightDescriptor (command and path)" do
      with_checked_pool do |_pool|
        cmd_desc = Arrow::Flight::FlightDescriptor.for_command("SELECT 1")
        decoded_cmd = Arrow::Flight::FlightDescriptor.from_proto(cmd_desc.to_proto)
        decoded_cmd.type.should eq(Arrow::Flight::DescriptorType::Cmd)
        String.new(decoded_cmd.cmd).should eq("SELECT 1")
        decoded_cmd.path.should be_empty

        path_desc = Arrow::Flight::FlightDescriptor.for_path(["catalog", "db", "events"])
        decoded_path = Arrow::Flight::FlightDescriptor.from_proto(path_desc.to_proto)
        decoded_path.type.should eq(Arrow::Flight::DescriptorType::Path)
        decoded_path.cmd.should be_empty
        decoded_path.path.should eq(["catalog", "db", "events"])
      end
    end

    it "round-trips FlightInfo with schema bytes, descriptor, endpoints, and totals" do
      with_checked_pool do |_pool|
        schema_bytes = Bytes[0x01, 0x02, 0x03, 0x04]
        desc = Arrow::Flight::FlightDescriptor.for_command("SELECT id, amount FROM orders")
        ep1 = Arrow::Flight::FlightEndpoint.new(
          Arrow::Flight::Ticket.new("ticket-part-0"),
          [Arrow::Flight::Location.new("grpc+tcp://127.0.0.1:8815")]
        )
        ep2 = Arrow::Flight::FlightEndpoint.new(
          Arrow::Flight::Ticket.new("ticket-part-1"),
          [
            Arrow::Flight::Location.new("grpc+tcp://127.0.0.1:8815"),
            Arrow::Flight::Location.new("grpc+tcp://127.0.0.1:8816"),
          ]
        )

        info = Arrow::Flight::FlightInfo.new(
          schema_bytes: schema_bytes,
          descriptor: desc,
          endpoints: [ep1, ep2],
          total_records: 12_345_i64,
          total_bytes: 987_654_i64,
        )

        decoded = Arrow::Flight::FlightInfo.from_proto(info.to_proto)
        decoded.schema_bytes.should eq(schema_bytes)
        decoded.descriptor.type.should eq(Arrow::Flight::DescriptorType::Cmd)
        String.new(decoded.descriptor.cmd).should eq("SELECT id, amount FROM orders")
        decoded.endpoints.size.should eq(2)
        String.new(decoded.endpoints[0].ticket.ticket).should eq("ticket-part-0")
        decoded.endpoints[0].locations.map(&.uri).should eq(["grpc+tcp://127.0.0.1:8815"])
        String.new(decoded.endpoints[1].ticket.ticket).should eq("ticket-part-1")
        decoded.endpoints[1].locations.map(&.uri).should eq(["grpc+tcp://127.0.0.1:8815", "grpc+tcp://127.0.0.1:8816"])
        decoded.total_records.should eq(12_345_i64)
        decoded.total_bytes.should eq(987_654_i64)
      end
    end

    it "round-trips FlightData (including field 1000 data_body), Action, ActionResult, PutResult, and Criteria" do
      with_checked_pool do |_pool|
        fd = Arrow::Flight::FlightData.new(
          descriptor: Arrow::Flight::FlightDescriptor.for_path(["metrics"]),
          data_header: Bytes[0xAA, 0xBB],
          app_metadata: "meta-v1".to_slice,
          data_body: Bytes[0x10, 0x20, 0x30, 0x40, 0x50],
        )
        decoded_fd = Arrow::Flight::FlightData.from_proto(fd.to_proto)
        decoded_fd.descriptor.not_nil!.path.should eq(["metrics"])
        decoded_fd.data_header.should eq(Bytes[0xAA, 0xBB])
        String.new(decoded_fd.app_metadata).should eq("meta-v1")
        decoded_fd.data_body.should eq(Bytes[0x10, 0x20, 0x30, 0x40, 0x50])

        action = Arrow::Flight::Action.new("CreatePreparedStatement", "SELECT 42".to_slice)
        decoded_action = Arrow::Flight::Action.from_proto(action.to_proto)
        decoded_action.type.should eq("CreatePreparedStatement")
        String.new(decoded_action.body).should eq("SELECT 42")

        result = Arrow::Flight::ActionResult.new("handle-123".to_slice)
        String.new(Arrow::Flight::ActionResult.from_proto(result.to_proto).body).should eq("handle-123")

        put_res = Arrow::Flight::PutResult.new("rows=10".to_slice)
        String.new(Arrow::Flight::PutResult.from_proto(put_res.to_proto).app_metadata).should eq("rows=10")

        criteria = Arrow::Flight::Criteria.new("table=events".to_slice)
        String.new(Arrow::Flight::Criteria.from_proto(criteria.to_proto).expression).should eq("table=events")
      end
    end

    it "round-trips negative Int32/Int64 varints as 10-byte two's-complement without OverflowError" do
      w = Arrow::Flight::Protobuf::Writer.new
      w.write_varint_field(1, -1_i32)
      w.write_varint_field(2, -1_i64)
      w.write_int32_field(3, Int32::MIN)
      w.write_int64_field(4, Int64::MIN)
      w.write_int64_field(5, -42_i64)

      raw = w.to_slice
      # Field 1 tag (0x08) + 10-byte varint for -1 (9x 0xFF + 0x01)
      raw[0].should eq(0x08_u8)
      raw[1, 10].should eq(Bytes[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01])

      v1 = 0_i32
      v2 = 0_i64
      v3 = 0_i32
      v4 = 0_i64
      v5 = 0_i64
      r = Arrow::Flight::Protobuf::Reader.new(raw)
      r.each_field do |fn, wt|
        case fn
        when 1 then v1 = r.read_int32
        when 2 then v2 = r.read_int64
        when 3 then v3 = r.read_int32
        when 4 then v4 = r.read_int64
        when 5 then v5 = r.read_int64
        else        r.skip(wt)
        end
      end
      v1.should eq(-1_i32)
      v2.should eq(-1_i64)
      v3.should eq(Int32::MIN)
      v4.should eq(Int64::MIN)
      v5.should eq(-42_i64)
    end

    it "losslessly round-trips FlightInfo total_records/total_bytes for -1, 0, and positive values plus ordered & app_metadata" do
      desc = Arrow::Flight::FlightDescriptor.for_command("SELECT 1")

      # Unknown (-1, -1) MUST be explicitly encoded on wire and decode back to -1
      info_unknown = Arrow::Flight::FlightInfo.new(
        schema_bytes: Bytes[1, 2],
        descriptor: desc,
        total_records: -1_i64,
        total_bytes: -1_i64,
      )
      dec_unknown = Arrow::Flight::FlightInfo.from_proto(info_unknown.to_proto)
      dec_unknown.total_records.should eq(-1_i64)
      dec_unknown.total_bytes.should eq(-1_i64)
      dec_unknown.ordered?.should be_false
      dec_unknown.app_metadata.should be_empty

      # Zero (0, 0) MUST round-trip back to 0 (NOT -1!)
      info_zero = Arrow::Flight::FlightInfo.new(
        schema_bytes: Bytes[1, 2],
        descriptor: desc,
        total_records: 0_i64,
        total_bytes: 0_i64,
        ordered: true,
        app_metadata: "ordered-empty".to_slice,
      )
      dec_zero = Arrow::Flight::FlightInfo.from_proto(info_zero.to_proto)
      dec_zero.total_records.should eq(0_i64)
      dec_zero.total_bytes.should eq(0_i64)
      dec_zero.ordered?.should be_true
      String.new(dec_zero.app_metadata).should eq("ordered-empty")

      # Mixed (0 records, -1 bytes)
      info_mixed = Arrow::Flight::FlightInfo.new(
        schema_bytes: Bytes[1, 2],
        descriptor: desc,
        total_records: 0_i64,
        total_bytes: -1_i64,
      )
      dec_mixed = Arrow::Flight::FlightInfo.from_proto(info_mixed.to_proto)
      dec_mixed.total_records.should eq(0_i64)
      dec_mixed.total_bytes.should eq(-1_i64)
    end

    it "rejects malformed wire inputs: huge lengths, field 0, overflowing varints, truncated fixed fields, bad wire types" do
      # 1. Malicious 1 GiB length-delimited field on tiny buffer -> immediate Protobuf::Error, zero allocation
      huge_len = IO::Memory.new
      huge_len.write_byte(0x0A_u8) # field 1, WIRE_LEN
      # varint 0x40000000 (1 GiB): 0x80 0x80 0x80 0x80 0x04
      huge_len.write(Bytes[0x80, 0x80, 0x80, 0x80, 0x04, 0xAA, 0xBB])
      expect_raises(Arrow::Flight::Protobuf::Error, /exceeds remaining/) do
        r = Arrow::Flight::Protobuf::Reader.new(huge_len.to_slice)
        r.each_field { |_fn, _wt| r.read_bytes }
      end
      expect_raises(Arrow::Flight::Protobuf::Error, /exceeds remaining/) do
        r = Arrow::Flight::Protobuf::Reader.new(huge_len.to_slice)
        r.each_field { |_fn, wt| r.skip(wt) }
      end

      # 2. Field number 0
      expect_raises(Arrow::Flight::Protobuf::Error, /field number/) do
        r = Arrow::Flight::Protobuf::Reader.new(Bytes[0x00, 0x01])
        r.each_field { |_fn, wt| r.skip(wt) }
      end

      # 3. Overflowing >10-byte varint
      expect_raises(Arrow::Flight::Protobuf::Error, /overflow/) do
        r = Arrow::Flight::Protobuf::Reader.new(Bytes[0x08, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01])
        r.each_field { |_fn, _wt| r.read_varint }
      end

      # 4. 10th byte > 1 overflows uint64
      expect_raises(Arrow::Flight::Protobuf::Error, /overflow/) do
        r = Arrow::Flight::Protobuf::Reader.new(Bytes[0x08, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x02])
        r.each_field { |_fn, _wt| r.read_varint }
      end

      # 5. Truncated fixed64 / fixed32
      expect_raises(Arrow::Flight::Protobuf::Error, /EOF/) do
        r = Arrow::Flight::Protobuf::Reader.new(Bytes[0x09, 1, 2, 3])
        r.each_field { |_fn, wt| r.skip(wt) }
      end
      expect_raises(Arrow::Flight::Protobuf::Error, /EOF/) do
        r = Arrow::Flight::Protobuf::Reader.new(Bytes[0x0D, 1, 2])
        r.each_field { |_fn, _wt| r.read_fixed32 }
      end

      # 6. Invalid wire type 6
      expect_raises(Arrow::Flight::Protobuf::Error, /wire type/) do
        r = Arrow::Flight::Protobuf::Reader.new(Bytes[0x0E])
        r.each_field { |_fn, wt| r.skip(wt) }
      end
    end

    it "encodes and decodes bool, sint32/64, fixed32/64, sfixed32/64, float, double, packed arrays, maps, and UnknownField" do
      w = Arrow::Flight::Protobuf::Writer.new
      w.write_bool_field(1, true)
      w.write_bool_field(2, false) # omitted
      w.write_sint32_field(3, -123_456)
      w.write_sint64_field(4, Int64::MIN)
      w.write_fixed32_field(5, 0xDEADBEEF_u32)
      w.write_fixed64_field(6, 0x0123456789ABCDEF_u64)
      w.write_sfixed32_field(7, -99999)
      w.write_sfixed64_field(8, -9_876_543_210_i64)
      w.write_float_field(9, -3.5_f32)
      w.write_double_field(10, 2.718281828459045_f64)
      w.write_packed_varint_field(11, [-1_i64, 0_i64, 1_i64, 300_i64])
      w.write_packed_sint32_field(12, [0, -1, 1, -2, 2, Int32::MIN, Int32::MAX])
      w.write_packed_fixed32_field(13, [1_u32, 2_u32, 0xFFFFFFFF_u32])
      w.write_packed_double_field(14, [-1.25, 0.0, 42.5])
      w.write_packed_bool_field(15, [true, false, true])
      w.write_string_map_field(16, {"env" => "prod", "region" => "us-east-1"})
      # Unknown fields for forward-compat round-trip
      w.write_varint_field(90, 777_u64)
      w.write_fixed32_field(91, 0x11223344_u32)
      w.write_fixed64_field(92, 0xAABBCCDDEEFF0011_u64)
      w.write_string_field(93, "future-extension")

      b1 = false
      s3 = 0_i32
      s4 = 0_i64
      f5 = 0_u32
      f6 = 0_u64
      sf7 = 0_i32
      sf8 = 0_i64
      fl9 = 0.0_f32
      db10 = 0.0_f64
      pk11 = [] of Int64
      pk12 = [] of Int32
      pk13 = [] of UInt32
      pk14 = [] of Float64
      pk15 = [] of Bool
      map16 = {} of String => String
      unknowns = [] of Arrow::Flight::Protobuf::UnknownField

      r = Arrow::Flight::Protobuf::Reader.new(w.to_slice)
      r.each_field do |fn, wt|
        case fn
        when  1 then b1 = r.read_bool
        when  3 then s3 = r.read_sint32
        when  4 then s4 = r.read_sint64
        when  5 then f5 = r.read_fixed32
        when  6 then f6 = r.read_fixed64
        when  7 then sf7 = r.read_sfixed32
        when  8 then sf8 = r.read_sfixed64
        when  9 then fl9 = r.read_float
        when 10 then db10 = r.read_double
        when 11 then pk11 = r.read_packed_int64s
        when 12 then pk12 = r.read_packed_sint32s
        when 13 then pk13 = r.read_packed_fixed32s
        when 14 then pk14 = r.read_packed_doubles
        when 15 then pk15 = r.read_packed_bools
        when 16
          k, v = r.read_string_map_entry
          map16[k] = v
        else
          unknowns << r.read_raw_field(fn, wt)
        end
      end

      b1.should be_true
      s3.should eq(-123_456)
      s4.should eq(Int64::MIN)
      f5.should eq(0xDEADBEEF_u32)
      f6.should eq(0x0123456789ABCDEF_u64)
      sf7.should eq(-99999)
      sf8.should eq(-9_876_543_210_i64)
      fl9.should eq(-3.5_f32)
      db10.should eq(2.718281828459045_f64)
      pk11.should eq([-1_i64, 0_i64, 1_i64, 300_i64])
      pk12.should eq([0, -1, 1, -2, 2, Int32::MIN, Int32::MAX])
      pk13.should eq([1_u32, 2_u32, 0xFFFFFFFF_u32])
      pk14.should eq([-1.25, 0.0, 42.5])
      pk15.should eq([true, false, true])
      map16.should eq({"env" => "prod", "region" => "us-east-1"})
      unknowns.size.should eq(4)

      # Re-encode captured UnknownFields and verify exact values survive!
      w2 = Arrow::Flight::Protobuf::Writer.new
      unknowns.each { |uf| w2.write_unknown_field(uf) }
      r2 = Arrow::Flight::Protobuf::Reader.new(w2.to_slice)
      u90 = 0_u64
      u91 = 0_u32
      u92 = 0_u64
      u93 = ""
      r2.each_field do |fn, wt|
        case fn
        when 90 then u90 = r2.read_varint
        when 91 then u91 = r2.read_fixed32
        when 92 then u92 = r2.read_fixed64
        when 93 then u93 = r2.read_string
        else         r2.skip(wt)
        end
      end
      u90.should eq(777_u64)
      u91.should eq(0x11223344_u32)
      u92.should eq(0xAABBCCDDEEFF0011_u64)
      u93.should eq("future-extension")
    end

    it "round-trips FlightEndpoint expiration_time/app_metadata and all additional Flight.proto messages" do
      exp = Time.utc(2027, 6, 15, 12, 30, 45, nanosecond: 123_456_789)
      ep = Arrow::Flight::FlightEndpoint.new(
        ticket: Arrow::Flight::Ticket.new("tk-exp"),
        locations: [Arrow::Flight::Location.new("grpc+tls://flight.example.com:443")],
        expiration_time: exp,
        app_metadata: "ep-meta".to_slice,
      )
      dec_ep = Arrow::Flight::FlightEndpoint.from_proto(ep.to_proto)
      String.new(dec_ep.ticket.ticket).should eq("tk-exp")
      dec_ep.locations.map(&.uri).should eq(["grpc+tls://flight.example.com:443"])
      dec_ep.expiration_time.should eq(exp)
      String.new(dec_ep.app_metadata).should eq("ep-meta")

      sr = Arrow::Flight::SchemaResult.new(Bytes[0xFF, 0xFF, 0xFF, 0xFF, 0x10])
      Arrow::Flight::SchemaResult.from_proto(sr.to_proto).schema.should eq(sr.schema)

      hreq = Arrow::Flight::HandshakeRequest.new(2_u64, "auth-blob".to_slice)
      dec_hreq = Arrow::Flight::HandshakeRequest.from_proto(hreq.to_proto)
      dec_hreq.protocol_version.should eq(2_u64)
      String.new(dec_hreq.payload).should eq("auth-blob")

      hres = Arrow::Flight::HandshakeResponse.new(2_u64, "bearer-token".to_slice)
      dec_hres = Arrow::Flight::HandshakeResponse.from_proto(hres.to_proto)
      dec_hres.protocol_version.should eq(2_u64)
      String.new(dec_hres.payload).should eq("bearer-token")

      auth = Arrow::Flight::BasicAuth.new("alice", "s3cr3t")
      auth_wire = auth.to_proto
      # Verify official Flight.proto field numbers (username=2 -> 0x12, password=3 -> 0x1A)
      auth_wire[0].should eq(0x12_u8)
      dec_auth = Arrow::Flight::BasicAuth.from_proto(auth_wire)
      dec_auth.username.should eq("alice")
      dec_auth.password.should eq("s3cr3t")

      at = Arrow::Flight::ActionType.new("CancelFlightInfo", "Cancels an active query")
      dec_at = Arrow::Flight::ActionType.from_proto(at.to_proto)
      dec_at.type.should eq("CancelFlightInfo")
      dec_at.description.should eq("Cancels an active query")

      fi = Arrow::Flight::FlightInfo.new(Bytes[1, 2, 3], Arrow::Flight::FlightDescriptor.for_command("SELECT 42"), [ep], 10_i64, 80_i64)
      creq = Arrow::Flight::CancelFlightInfoRequest.new(fi)
      dec_creq = Arrow::Flight::CancelFlightInfoRequest.from_proto(creq.to_proto)
      String.new(dec_creq.info.descriptor.cmd).should eq("SELECT 42")
      dec_creq.info.total_records.should eq(10_i64)

      cres = Arrow::Flight::CancelFlightInfoResult.new(Arrow::Flight::CancelStatus::Cancelled)
      Arrow::Flight::CancelFlightInfoResult.from_proto(cres.to_proto).status.should eq(Arrow::Flight::CancelStatus::Cancelled)
    end

    it "ignores known fields with another wire type, as unknown ones" do
      endpoint = Arrow::Flight::FlightEndpoint.new(
        Arrow::Flight::Ticket.new("t"), [Arrow::Flight::Location.new("grpc://a:1")], Time.utc(2027, 1, 1, nanosecond: 5), "m".to_slice
      )
      info = Arrow::Flight::FlightInfo.new(
        Bytes[1, 2], Arrow::Flight::FlightDescriptor.for_command("q"), [endpoint], 10_i64, 80_i64, ordered: true, app_metadata: "m".to_slice
      )
      {
        endpoint, info, endpoint.ticket, endpoint.locations[0], info.descriptor,
        Arrow::Flight::FlightDescriptor.for_path(["a"]),
        Arrow::Flight::PollInfo.new(info, info.descriptor, 0.5, Time.utc(2027, 1, 1)),
        Arrow::Flight::FlightData.new(info.descriptor, Bytes[1], Bytes[2], Bytes[3]),
        Arrow::Flight::SchemaResult.new(Bytes[1]),
        Arrow::Flight::HandshakeRequest.new(2_u64, Bytes[1]),
        Arrow::Flight::HandshakeResponse.new(2_u64, Bytes[1]),
        Arrow::Flight::BasicAuth.new("u", "p"),
        Arrow::Flight::ActionType.new("t", "d"),
        Arrow::Flight::Action.new("t", Bytes[1]),
        Arrow::Flight::ActionResult.new(Bytes[1]),
        Arrow::Flight::PutResult.new(Bytes[1]),
        Arrow::Flight::Criteria.new(Bytes[1]),
        Arrow::Flight::CancelFlightInfoRequest.new(info),
        Arrow::Flight::CancelFlightInfoResult.new(Arrow::Flight::CancelStatus::Cancelled),
        Arrow::Flight::RenewFlightEndpointRequest.new(endpoint),
      }.each do |message|
        expect_mistyped_ignored(message.to_proto) { |bytes| message.class.from_proto(bytes).to_proto }
      end

      data = Arrow::Flight::FlightData.new(nil, Bytes[1], Bytes[2], Bytes[3]).to_proto
      expect_mistyped_ignored(data) do |bytes|
        view = Arrow::Flight::WireCodec.parse_flight_data(bytes)
        Arrow::Flight::FlightData.new(view.descriptor, view.header, view.app_metadata, view.body).to_proto
      end
    end
  end
end
