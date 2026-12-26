require "arrow-buffer"

require "uri"

module Arrow
  module Flight
    # Spec-compliant Protobuf v3 wire encoder/decoder implementing
    # Apache Arrow's official `arrow.flight.protocol` (`Flight.proto`) messages.
    module Protobuf
      # Protobuf wire type 0: variable-length integers (`int32`, `int64`, `uint32`, `uint64`, `sint32`, `sint64`, `bool`, `enum`).
      WIRE_VARINT = 0_u8
      # Protobuf wire type 1: 64-bit fixed-width values (`fixed64`, `sfixed64`, `double`).
      WIRE_FIXED64 = 1_u8
      # Protobuf wire type 2: length-delimited values (`string`, `bytes`, embedded messages, packed repeated fields).
      WIRE_LEN = 2_u8
      # Protobuf wire type 5: 32-bit fixed-width values (`fixed32`, `sfixed32`, `float`).
      WIRE_FIXED32 = 5_u8

      # Raised when a Protobuf wire payload is truncated, malformed, or overflows varint bounds.
      class Error < Arrow::Error
      end

      # Captured unknown wire field allowing lossless round-tripping of forward-compatible
      # protobuf extensions / unknown fields.
      struct UnknownField
        # Protobuf field number.
        getter field_num : Int32
        # Protobuf wire type discriminator (`WIRE_VARINT`, `WIRE_FIXED64`, `WIRE_LEN`, or `WIRE_FIXED32`).
        getter wire_type : UInt8
        # Raw wire-encoded bytes for this field's payload.
        getter raw_bytes : Bytes

        # Creates an `UnknownField` entry.
        def initialize(@field_num : Int32, @wire_type : UInt8, @raw_bytes : Bytes)
        end
      end

      # ZigZag encoding for signed 32-bit integers (`sint32`).
      @[AlwaysInline]
      def self.encode_zigzag32(value : Int32) : UInt32
        ((value << 1) ^ (value >> 31)).unsafe_as(UInt32)
      end

      # ZigZag decoding for signed 32-bit integers (`sint32`).
      @[AlwaysInline]
      def self.decode_zigzag32(value : UInt32) : Int32
        ((value >> 1) ^ (0_u32 &- (value & 1_u32))).unsafe_as(Int32)
      end

      # ZigZag encoding for signed 64-bit integers (`sint64`).
      @[AlwaysInline]
      def self.encode_zigzag64(value : Int64) : UInt64
        ((value << 1) ^ (value >> 63)).unsafe_as(UInt64)
      end

      # ZigZag decoding for signed 64-bit integers (`sint64`).
      @[AlwaysInline]
      def self.decode_zigzag64(value : UInt64) : Int64
        ((value >> 1) ^ (0_u64 &- (value & 1_u64))).unsafe_as(Int64)
      end

      # Encodes a Crystal `Time` as `google.protobuf.Timestamp` (seconds=1, nanos=2).
      def self.encode_timestamp(time : Time) : Bytes
        encode_fast { |w| encode_timestamp_to(time, w) }
      end

      # :nodoc:
      def self.encode_timestamp_to(time : Time, w : FastWriterRef) : Nil
        utc = time.to_utc
        w.write_int64_field(1, utc.to_unix)
        w.write_int32_field(2, utc.nanosecond)
      end

      # Decodes a `google.protobuf.Timestamp` message into a UTC Crystal `Time`.
      def self.decode_timestamp(bytes : Bytes) : Time
        decode_timestamp_from(SliceReader.new(bytes))
      end

      # :nodoc:
      def self.decode_timestamp_from(r : SliceReader) : Time
        seconds = 0_i64
        nanos = 0_i32
        r.each_field(varint: {1, 2}) do |fn, wt|
          case fn
          when 1 then seconds = r.read_int64
          when 2 then nanos = r.read_int32
          else        r.skip(wt)
          end
        end
        # Range allowed by `google.protobuf.Timestamp`: years 0001 through 9999
        unless -62_135_596_800_i64 <= seconds <= 253_402_300_799_i64 && 0 <= nanos <= 999_999_999
          raise Protobuf::Error.new("Timestamp out of range: seconds=#{seconds} nanos=#{nanos}")
        end
        Time.unix(seconds) + nanos.nanoseconds
      end

      # :nodoc:
      class Writer
        @io = IO::Memory.new

        def to_slice : Bytes
          @io.to_slice
        end

        def write_varint_field(field_num : Int32, value : Int64 | UInt64 | Int32 | UInt32) : Nil
          v = case value
              when Int32  then value.to_i64.unsafe_as(UInt64)
              when Int64  then value.unsafe_as(UInt64)
              when UInt32 then value.to_u64
              else             value
              end
          return if v == 0_u64
          write_tag(field_num, WIRE_VARINT)
          write_varint(v)
        end

        def write_int32_field(field_num : Int32, value : Int32) : Nil
          return if value == 0
          write_tag(field_num, WIRE_VARINT)
          write_varint(value.to_i64.unsafe_as(UInt64))
        end

        def write_int64_field(field_num : Int32, value : Int64) : Nil
          return if value == 0_i64
          write_tag(field_num, WIRE_VARINT)
          write_varint(value.unsafe_as(UInt64))
        end

        def write_uint32_field(field_num : Int32, value : UInt32) : Nil
          return if value == 0_u32
          write_tag(field_num, WIRE_VARINT)
          write_varint(value.to_u64)
        end

        def write_uint64_field(field_num : Int32, value : UInt64) : Nil
          return if value == 0_u64
          write_tag(field_num, WIRE_VARINT)
          write_varint(value)
        end

        def write_bool_field(field_num : Int32, value : Bool) : Nil
          return unless value
          write_tag(field_num, WIRE_VARINT)
          @io.write_byte(1_u8)
        end

        def write_sint32_field(field_num : Int32, value : Int32) : Nil
          return if value == 0
          write_tag(field_num, WIRE_VARINT)
          write_varint(Protobuf.encode_zigzag32(value).to_u64)
        end

        def write_sint64_field(field_num : Int32, value : Int64) : Nil
          return if value == 0_i64
          write_tag(field_num, WIRE_VARINT)
          write_varint(Protobuf.encode_zigzag64(value))
        end

        def write_fixed32_field(field_num : Int32, value : UInt32) : Nil
          return if value == 0_u32
          write_tag(field_num, WIRE_FIXED32)
          @io.write_bytes(value, IO::ByteFormat::LittleEndian)
        end

        def write_fixed64_field(field_num : Int32, value : UInt64) : Nil
          return if value == 0_u64
          write_tag(field_num, WIRE_FIXED64)
          @io.write_bytes(value, IO::ByteFormat::LittleEndian)
        end

        def write_sfixed32_field(field_num : Int32, value : Int32) : Nil
          return if value == 0
          write_tag(field_num, WIRE_FIXED32)
          @io.write_bytes(value, IO::ByteFormat::LittleEndian)
        end

        def write_sfixed64_field(field_num : Int32, value : Int64) : Nil
          return if value == 0_i64
          write_tag(field_num, WIRE_FIXED64)
          @io.write_bytes(value, IO::ByteFormat::LittleEndian)
        end

        def write_float_field(field_num : Int32, value : Float32) : Nil
          bits = value.unsafe_as(UInt32)
          return if bits == 0_u32
          write_tag(field_num, WIRE_FIXED32)
          @io.write_bytes(bits, IO::ByteFormat::LittleEndian)
        end

        def write_double_field(field_num : Int32, value : Float64) : Nil
          bits = value.unsafe_as(UInt64)
          return if bits == 0_u64
          write_tag(field_num, WIRE_FIXED64)
          @io.write_bytes(bits, IO::ByteFormat::LittleEndian)
        end

        def write_bytes_field(field_num : Int32, bytes : Bytes) : Nil
          return if bytes.empty?
          write_tag(field_num, WIRE_LEN)
          write_varint(bytes.size.to_u64)
          @io.write(bytes)
        end

        def write_string_field(field_num : Int32, str : String) : Nil
          write_bytes_field(field_num, str.to_slice)
        end

        def write_message_field(field_num : Int32, msg_bytes : Bytes) : Nil
          write_tag(field_num, WIRE_LEN)
          write_varint(msg_bytes.size.to_u64)
          @io.write(msg_bytes) if msg_bytes.size > 0
        end

        # Packed repeated field encoders (proto3 default for scalar repeated fields).
        def write_packed_varint_field(field_num : Int32, values : Indexable(Int64 | UInt64 | Int32 | UInt32)) : Nil
          return if values.empty?
          buf = IO::Memory.new(values.size * 2)
          values.each do |value|
            v = case value
                when Int32  then value.to_i64.unsafe_as(UInt64)
                when Int64  then value.unsafe_as(UInt64)
                when UInt32 then value.to_u64
                else             value
                end
            write_varint_to(buf, v)
          end
          write_bytes_field(field_num, buf.to_slice)
        end

        def write_packed_bool_field(field_num : Int32, values : Indexable(Bool)) : Nil
          return if values.empty?
          buf = Bytes.new(values.size) { |i| values[i] ? 1_u8 : 0_u8 }
          write_bytes_field(field_num, buf)
        end

        def write_packed_sint32_field(field_num : Int32, values : Indexable(Int32)) : Nil
          return if values.empty?
          buf = IO::Memory.new(values.size * 2)
          values.each { |v| write_varint_to(buf, Protobuf.encode_zigzag32(v).to_u64) }
          write_bytes_field(field_num, buf.to_slice)
        end

        def write_packed_sint64_field(field_num : Int32, values : Indexable(Int64)) : Nil
          return if values.empty?
          buf = IO::Memory.new(values.size * 2)
          values.each { |v| write_varint_to(buf, Protobuf.encode_zigzag64(v)) }
          write_bytes_field(field_num, buf.to_slice)
        end

        def write_packed_fixed32_field(field_num : Int32, values : Indexable(UInt32)) : Nil
          return if values.empty?
          buf = IO::Memory.new(values.size * 4)
          values.each { |v| buf.write_bytes(v, IO::ByteFormat::LittleEndian) }
          write_bytes_field(field_num, buf.to_slice)
        end

        def write_packed_fixed64_field(field_num : Int32, values : Indexable(UInt64)) : Nil
          return if values.empty?
          buf = IO::Memory.new(values.size * 8)
          values.each { |v| buf.write_bytes(v, IO::ByteFormat::LittleEndian) }
          write_bytes_field(field_num, buf.to_slice)
        end

        def write_packed_sfixed32_field(field_num : Int32, values : Indexable(Int32)) : Nil
          return if values.empty?
          buf = IO::Memory.new(values.size * 4)
          values.each { |v| buf.write_bytes(v, IO::ByteFormat::LittleEndian) }
          write_bytes_field(field_num, buf.to_slice)
        end

        def write_packed_sfixed64_field(field_num : Int32, values : Indexable(Int64)) : Nil
          return if values.empty?
          buf = IO::Memory.new(values.size * 8)
          values.each { |v| buf.write_bytes(v, IO::ByteFormat::LittleEndian) }
          write_bytes_field(field_num, buf.to_slice)
        end

        def write_packed_float_field(field_num : Int32, values : Indexable(Float32)) : Nil
          return if values.empty?
          buf = IO::Memory.new(values.size * 4)
          values.each { |v| buf.write_bytes(v.unsafe_as(UInt32), IO::ByteFormat::LittleEndian) }
          write_bytes_field(field_num, buf.to_slice)
        end

        def write_packed_double_field(field_num : Int32, values : Indexable(Float64)) : Nil
          return if values.empty?
          buf = IO::Memory.new(values.size * 8)
          values.each { |v| buf.write_bytes(v.unsafe_as(UInt64), IO::ByteFormat::LittleEndian) }
          write_bytes_field(field_num, buf.to_slice)
        end

        # Writes a single `map<K, V>` entry submessage (field 1 = key, field 2 = value).
        def write_map_entry(field_num : Int32, & : Writer ->) : Nil
          entry = Writer.new
          yield entry
          write_message_field(field_num, entry.to_slice)
        end

        # Convenience helper to encode a `map<string, string>` field.
        def write_string_map_field(field_num : Int32, map : Hash(String, String)) : Nil
          map.each do |k, v|
            write_map_entry(field_num) do |ew|
              ew.write_string_field(1, k)
              ew.write_string_field(2, v)
            end
          end
        end

        # Re-encodes a previously captured `UnknownField` losslessly.
        def write_unknown_field(field : UnknownField) : Nil
          write_tag(field.field_num, field.wire_type)
          case field.wire_type
          when WIRE_VARINT
            @io.write(field.raw_bytes)
          when WIRE_FIXED64
            raise Protobuf::Error.new("Invalid fixed64 UnknownField byte size: #{field.raw_bytes.size}") unless field.raw_bytes.size == 8
            @io.write(field.raw_bytes)
          when WIRE_FIXED32
            raise Protobuf::Error.new("Invalid fixed32 UnknownField byte size: #{field.raw_bytes.size}") unless field.raw_bytes.size == 4
            @io.write(field.raw_bytes)
          when WIRE_LEN
            write_varint(field.raw_bytes.size.to_u64)
            @io.write(field.raw_bytes) unless field.raw_bytes.empty?
          else
            raise Protobuf::Error.new("Unsupported UnknownField wire type: #{field.wire_type}")
          end
        end

        private def write_tag(field_num : Int32, wire_type : UInt8) : Nil
          raise ArgumentError.new("Protobuf field number must be positive, got #{field_num}") if field_num <= 0
          write_varint(((field_num.to_u64 << 3) | wire_type.to_u64))
        end

        private def write_varint(value : UInt64) : Nil
          write_varint_to(@io, value)
        end

        private def write_varint_to(io : IO, value : UInt64) : Nil
          v = value
          loop do
            b = (v & 0x7F_u64).to_u8
            v >>= 7
            if v != 0_u64
              io.write_byte(b | 0x80_u8)
            else
              io.write_byte(b)
              break
            end
          end
        end
      end

      # :nodoc:
      class Reader
        @io : IO::Memory
        @len : Int32

        def initialize(bytes : Bytes)
          @io = IO::Memory.new(bytes, writable: false)
          @len = bytes.size
        end

        def remaining : Int32
          @len - @io.pos
        end

        def each_field(&) : Nil
          while @io.pos < @len
            tag = read_varint
            raw_field = tag >> 3
            if raw_field == 0_u64 || raw_field > Int32::MAX.to_u64
              raise Protobuf::Error.new("Invalid Protobuf field number: #{raw_field}")
            end
            field_num = raw_field.to_i32
            wire_type = (tag & 0x07_u64).to_u8
            unless wire_type == WIRE_VARINT || wire_type == WIRE_FIXED64 || wire_type == WIRE_LEN || wire_type == WIRE_FIXED32
              raise Protobuf::Error.new("Unknown Protobuf wire type: #{wire_type}")
            end
            yield field_num, wire_type
          end
        end

        # Yields every field, those of the numbers named here only with the wire type they are named
        # for: with another one they are unknown fields, as for other decoders, and yielded as
        # number 0 to be skipped.
        def each_field(*, len = {0}, varint = {0}, fixed64 = {0}, &) : Nil
          each_field do |field_num, wire_type|
            known = case wire_type
                    when WIRE_LEN     then len.includes?(field_num)
                    when WIRE_VARINT  then varint.includes?(field_num)
                    when WIRE_FIXED64 then fixed64.includes?(field_num)
                    else                   false
                    end
            yield (known ? field_num : 0), wire_type
          end
        end

        def read_varint : UInt64
          res = 0_u64
          shift = 0
          loop do
            b = @io.read_byte || raise Protobuf::Error.new("Unexpected EOF in Protobuf varint")
            if shift == 63
              if (b & 0x80_u8) != 0_u8 || b > 1_u8
                raise Protobuf::Error.new("Protobuf varint overflow")
              end
            end
            res |= ((b.to_u64 & 0x7F_u64) << shift)
            break if (b & 0x80_u8) == 0_u8
            shift += 7
            raise Protobuf::Error.new("Protobuf varint overflow") if shift > 63
          end
          res
        end

        def read_int32 : Int32
          read_varint.unsafe_as(Int64).to_i32!
        end

        def read_int64 : Int64
          read_varint.unsafe_as(Int64)
        end

        def read_uint32 : UInt32
          read_varint.to_u32!
        end

        def read_uint64 : UInt64
          read_varint
        end

        def read_bool : Bool
          read_varint != 0_u64
        end

        def read_sint32 : Int32
          Protobuf.decode_zigzag32(read_varint.to_u32!)
        end

        def read_sint64 : Int64
          Protobuf.decode_zigzag64(read_varint)
        end

        def read_fixed32 : UInt32
          ensure_remaining!(4)
          @io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
        end

        def read_fixed64 : UInt64
          ensure_remaining!(8)
          @io.read_bytes(UInt64, IO::ByteFormat::LittleEndian)
        end

        def read_sfixed32 : Int32
          ensure_remaining!(4)
          @io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
        end

        def read_sfixed64 : Int64
          ensure_remaining!(8)
          @io.read_bytes(Int64, IO::ByteFormat::LittleEndian)
        end

        def read_float : Float32
          read_fixed32.unsafe_as(Float32)
        end

        def read_double : Float64
          read_fixed64.unsafe_as(Float64)
        end

        def read_bytes : Bytes
          raw_len = read_varint
          rem = (@len - @io.pos).to_u64
          if raw_len > rem
            raise Protobuf::Error.new("Protobuf length-delimited field length #{raw_len} exceeds remaining #{rem} bytes")
          end
          sz = raw_len.to_i32
          return Bytes.empty if sz == 0
          buf = Bytes.new(sz)
          @io.read_fully(buf)
          buf
        end

        def read_string : String
          String.new(read_bytes)
        end

        # Packed repeated field decoders
        def read_packed_varints : Array(UInt64)
          sub = Reader.new(read_bytes)
          out = [] of UInt64
          while sub.remaining > 0
            out << sub.read_varint
          end
          out
        end

        def read_packed_int32s : Array(Int32)
          sub = Reader.new(read_bytes)
          out = [] of Int32
          while sub.remaining > 0
            out << sub.read_int32
          end
          out
        end

        def read_packed_int64s : Array(Int64)
          sub = Reader.new(read_bytes)
          out = [] of Int64
          while sub.remaining > 0
            out << sub.read_int64
          end
          out
        end

        def read_packed_bools : Array(Bool)
          sub = Reader.new(read_bytes)
          out = [] of Bool
          while sub.remaining > 0
            out << sub.read_bool
          end
          out
        end

        def read_packed_sint32s : Array(Int32)
          sub = Reader.new(read_bytes)
          out = [] of Int32
          while sub.remaining > 0
            out << sub.read_sint32
          end
          out
        end

        def read_packed_sint64s : Array(Int64)
          sub = Reader.new(read_bytes)
          out = [] of Int64
          while sub.remaining > 0
            out << sub.read_sint64
          end
          out
        end

        def read_packed_fixed32s : Array(UInt32)
          raw = read_bytes
          unless raw.size % 4 == 0
            raise Protobuf::Error.new("Packed fixed32 payload length #{raw.size} is not a multiple of 4")
          end
          sub = Reader.new(raw)
          out = Array(UInt32).new(raw.size // 4)
          while sub.remaining > 0
            out << sub.read_fixed32
          end
          out
        end

        def read_packed_fixed64s : Array(UInt64)
          raw = read_bytes
          unless raw.size % 8 == 0
            raise Protobuf::Error.new("Packed fixed64 payload length #{raw.size} is not a multiple of 8")
          end
          sub = Reader.new(raw)
          out = Array(UInt64).new(raw.size // 8)
          while sub.remaining > 0
            out << sub.read_fixed64
          end
          out
        end

        def read_packed_sfixed32s : Array(Int32)
          raw = read_bytes
          unless raw.size % 4 == 0
            raise Protobuf::Error.new("Packed sfixed32 payload length #{raw.size} is not a multiple of 4")
          end
          sub = Reader.new(raw)
          out = Array(Int32).new(raw.size // 4)
          while sub.remaining > 0
            out << sub.read_sfixed32
          end
          out
        end

        def read_packed_sfixed64s : Array(Int64)
          raw = read_bytes
          unless raw.size % 8 == 0
            raise Protobuf::Error.new("Packed sfixed64 payload length #{raw.size} is not a multiple of 8")
          end
          sub = Reader.new(raw)
          out = Array(Int64).new(raw.size // 8)
          while sub.remaining > 0
            out << sub.read_sfixed64
          end
          out
        end

        def read_packed_floats : Array(Float32)
          raw = read_bytes
          unless raw.size % 4 == 0
            raise Protobuf::Error.new("Packed float payload length #{raw.size} is not a multiple of 4")
          end
          sub = Reader.new(raw)
          out = Array(Float32).new(raw.size // 4)
          while sub.remaining > 0
            out << sub.read_float
          end
          out
        end

        def read_packed_doubles : Array(Float64)
          raw = read_bytes
          unless raw.size % 8 == 0
            raise Protobuf::Error.new("Packed double payload length #{raw.size} is not a multiple of 8")
          end
          sub = Reader.new(raw)
          out = Array(Float64).new(raw.size // 8)
          while sub.remaining > 0
            out << sub.read_double
          end
          out
        end

        # Decodes a `map<K, V>` entry submessage by yielding a sub-`Reader`.
        def read_map_entry(& : Reader ->) : Nil
          sub = Reader.new(read_bytes)
          yield sub
        end

        # Convenience decoder for a `map<string, string>` entry.
        def read_string_map_entry : {String, String}
          k = ""
          v = ""
          read_map_entry do |sub|
            sub.each_field(len: {1, 2}) do |fn, wt|
              case fn
              when 1 then k = sub.read_string
              when 2 then v = sub.read_string
              else        sub.skip(wt)
              end
            end
          end
          {k, v}
        end

        # Captures an unknown field's raw payload so it can be preserved and re-encoded.
        def read_raw_field(field_num : Int32, wire_type : UInt8) : UnknownField
          raw = case wire_type
                when WIRE_VARINT
                  start_pos = @io.pos
                  read_varint
                  end_pos = @io.pos
                  @io.pos = start_pos
                  buf = Bytes.new(end_pos - start_pos)
                  @io.read_fully(buf)
                  buf
                when WIRE_FIXED64
                  ensure_remaining!(8)
                  buf = Bytes.new(8)
                  @io.read_fully(buf)
                  buf
                when WIRE_FIXED32
                  ensure_remaining!(4)
                  buf = Bytes.new(4)
                  @io.read_fully(buf)
                  buf
                when WIRE_LEN
                  read_bytes
                else
                  raise Protobuf::Error.new("Unknown Protobuf wire type: #{wire_type}")
                end
          UnknownField.new(field_num, wire_type, raw)
        end

        def skip(wire_type : UInt8) : Nil
          case wire_type
          when WIRE_VARINT
            read_varint
          when WIRE_FIXED64
            ensure_remaining!(8)
            @io.skip(8)
          when WIRE_LEN
            raw_len = read_varint
            rem = (@len - @io.pos).to_u64
            if raw_len > rem
              raise Protobuf::Error.new("Protobuf length-delimited skip length #{raw_len} exceeds remaining #{rem} bytes")
            end
            @io.skip(raw_len.to_i32)
          when WIRE_FIXED32
            ensure_remaining!(4)
            @io.skip(4)
          else
            raise Protobuf::Error.new("Unknown Protobuf wire type: #{wire_type}")
          end
        end

        @[AlwaysInline]
        private def ensure_remaining!(needed : Int32) : Nil
          rem = @len - @io.pos
          if needed > rem
            raise Protobuf::Error.new("Unexpected EOF in Protobuf stream: needed #{needed} bytes, only #{rem} remaining")
          end
        end
      end

      # Returns the number of bytes required to encode unsigned `value` as a Protobuf base-128 varint.
      @[AlwaysInline]
      def self.varint_size(value : UInt64) : Int32
        return 1 if value < 0x80_u64
        return 2 if value < 0x4000_u64
        return 3 if value < 0x200000_u64
        return 4 if value < 0x10000000_u64
        v = value >> 28
        n = 5
        while v >= 0x80_u64
          v >>= 7
          n += 1
        end
        n
      end

      # Single-buffer, zero-sub-allocation Protobuf v3 wire encoder.
      # Starts writing into a caller-provided stack buffer or native buffer and
      # promotes to off-GC `LibC.malloc` memory only if capacity is exceeded.
      # Always pair with `#free` in an `ensure` block.

      # :nodoc:
      struct FastWriter
        getter ptr : Pointer(UInt8)
        getter len : Int32
        getter cap : Int32
        @heap_owned : Bool

        def initialize(@ptr : Pointer(UInt8), @cap : Int32, @heap_owned : Bool = false)
          @len = 0
        end

        def self.new_native(initial_capacity : Int32 = 4096) : FastWriter
          cap = Math.max(initial_capacity, 64)
          raw = LibC.malloc(LibC::SizeT.new(cap))
          raise Protobuf::Error.new("Failed to allocate #{cap}-byte protobuf buffer") if raw.null?
          new(raw.as(Pointer(UInt8)), cap, true)
        end

        @[AlwaysInline]
        def clear : Nil
          @len = 0
        end

        @[AlwaysInline]
        def rewind(saved_len : Int32) : Nil
          @len = saved_len
        end

        @[AlwaysInline]
        def free : Nil
          if @heap_owned && !@ptr.null?
            LibC.free(@ptr.as(Void*))
            @ptr = Pointer(UInt8).null
            @cap = 0
            @len = 0
            @heap_owned = false
          end
        end

        @[AlwaysInline]
        def to_slice : Bytes
          @len == 0 ? Bytes.empty : Bytes.new(@ptr, @len)
        end

        # Copies the encoded payload into a single exact-sized atomic GC `Bytes`.
        def to_gc_bytes : Bytes
          return Bytes.empty if @len == 0
          result = Bytes.new(@len)
          Intrinsics.memcpy(result.to_unsafe.as(Void*), @ptr.as(Void*), @len.to_u64, false)
          result
        end

        @[AlwaysInline]
        def ensure_capacity(needed : Int32) : Nil
          return if needed <= @cap
          grow(needed)
        end

        @[NoInline]
        private def grow(needed : Int32) : Nil
          raise Protobuf::Error.new("Protobuf buffer size overflow") if needed < 0
          new_cap = @cap.to_i64
          new_cap = 64_i64 if new_cap < 64_i64
          while new_cap < needed.to_i64
            new_cap <<= 1
          end
          new_cap = needed.to_i64 if new_cap > Int32::MAX.to_i64
          if @heap_owned
            raw = LibC.realloc(@ptr.as(Void*), LibC::SizeT.new(new_cap))
            raise Protobuf::Error.new("Failed to grow protobuf buffer to #{new_cap} bytes") if raw.null?
            @ptr = raw.as(Pointer(UInt8))
          else
            raw = LibC.malloc(LibC::SizeT.new(new_cap))
            raise Protobuf::Error.new("Failed to allocate #{new_cap}-byte protobuf buffer") if raw.null?
            Intrinsics.memcpy(raw, @ptr.as(Void*), @len.to_u64, false) if @len > 0
            @ptr = raw.as(Pointer(UInt8))
            @heap_owned = true
          end
          @cap = new_cap.to_i32
        end

        @[AlwaysInline]
        def reserve_tail(n : Int32) : Pointer(UInt8)
          ensure_capacity(@len + n)
          @ptr + @len
        end

        @[AlwaysInline]
        def advance(n : Int32) : Nil
          @len += n
        end

        @[AlwaysInline]
        def write_byte(b : UInt8) : Nil
          ensure_capacity(@len + 1)
          @ptr[@len] = b
          @len += 1
        end

        @[AlwaysInline]
        def write_raw_bytes(bytes : Bytes) : Nil
          n = bytes.size
          return if n == 0
          ensure_capacity(@len + n)
          Intrinsics.memcpy((@ptr + @len).as(Void*), bytes.to_unsafe.as(Void*), n.to_u64, false)
          @len += n
        end

        @[AlwaysInline]
        def write_raw_ptr(src : Pointer(UInt8), n : Int32) : Nil
          return if n == 0
          ensure_capacity(@len + n)
          Intrinsics.memcpy((@ptr + @len).as(Void*), src.as(Void*), n.to_u64, false)
          @len += n
        end

        @[AlwaysInline]
        def write_byte_unchecked(b : UInt8) : Nil
          @ptr[@len] = b
          @len += 1
        end

        @[AlwaysInline]
        def write_tag_unchecked(field_num : Int32, wire_type : UInt8) : Nil
          tag = (field_num.to_u64 << 3) | wire_type.to_u64
          if tag < 0x80_u64
            @ptr[@len] = tag.to_u8
            @len += 1
          else
            write_varint_unchecked(tag)
          end
        end

        @[AlwaysInline]
        def write_varint_unchecked(value : UInt64) : Nil
          if value < 0x80_u64
            @ptr[@len] = value.to_u8
            @len += 1
            return
          end
          v = value
          p = @ptr + @len
          i = 0
          while v >= 0x80_u64
            p[i] = ((v & 0x7F_u64) | 0x80_u64).to_u8
            v >>= 7
            i += 1
          end
          p[i] = v.to_u8
          @len += i + 1
        end

        @[AlwaysInline]
        def write_tag(field_num : Int32, wire_type : UInt8) : Nil
          tag = (field_num.to_u64 << 3) | wire_type.to_u64
          if tag < 0x80_u64
            write_byte(tag.to_u8)
          else
            write_varint(tag)
          end
        end

        @[AlwaysInline]
        def write_varint(value : UInt64) : Nil
          if value < 0x80_u64
            write_byte(value.to_u8)
            return
          end
          ensure_capacity(@len + 10)
          write_varint_unchecked(value)
        end

        @[AlwaysInline]
        def write_varint_field(field_num : Int32, value : Int64 | UInt64 | Int32 | UInt32, emit_default : Bool = false) : Nil
          v = case value
              when Int32  then value.to_i64.unsafe_as(UInt64)
              when Int64  then value.unsafe_as(UInt64)
              when UInt32 then value.to_u64
              else             value
              end
          return if !emit_default && v == 0_u64
          ensure_capacity(@len + 16)
          write_tag_unchecked(field_num, WIRE_VARINT)
          write_varint_unchecked(v)
        end

        @[AlwaysInline]
        def write_int32_field(field_num : Int32, value : Int32, emit_default : Bool = false) : Nil
          return if !emit_default && value == 0
          ensure_capacity(@len + 16)
          write_tag_unchecked(field_num, WIRE_VARINT)
          write_varint_unchecked(value.to_i64.unsafe_as(UInt64))
        end

        @[AlwaysInline]
        def write_int64_field(field_num : Int32, value : Int64, emit_default : Bool = false) : Nil
          return if !emit_default && value == 0_i64
          ensure_capacity(@len + 16)
          write_tag_unchecked(field_num, WIRE_VARINT)
          write_varint_unchecked(value.unsafe_as(UInt64))
        end

        @[AlwaysInline]
        def write_uint32_field(field_num : Int32, value : UInt32, emit_default : Bool = false) : Nil
          return if !emit_default && value == 0_u32
          ensure_capacity(@len + 12)
          write_tag_unchecked(field_num, WIRE_VARINT)
          write_varint_unchecked(value.to_u64)
        end

        @[AlwaysInline]
        def write_uint64_field(field_num : Int32, value : UInt64, emit_default : Bool = false) : Nil
          return if !emit_default && value == 0_u64
          ensure_capacity(@len + 16)
          write_tag_unchecked(field_num, WIRE_VARINT)
          write_varint_unchecked(value)
        end

        @[AlwaysInline]
        def write_bool_field(field_num : Int32, value : Bool, emit_default : Bool = false) : Nil
          return if !emit_default && !value
          ensure_capacity(@len + 8)
          write_tag_unchecked(field_num, WIRE_VARINT)
          @ptr[@len] = value ? 1_u8 : 0_u8
          @len += 1
        end

        @[AlwaysInline]
        def write_sint32_field(field_num : Int32, value : Int32, emit_default : Bool = false) : Nil
          return if !emit_default && value == 0
          ensure_capacity(@len + 12)
          write_tag_unchecked(field_num, WIRE_VARINT)
          write_varint_unchecked(Protobuf.encode_zigzag32(value).to_u64)
        end

        @[AlwaysInline]
        def write_sint64_field(field_num : Int32, value : Int64, emit_default : Bool = false) : Nil
          return if !emit_default && value == 0_i64
          ensure_capacity(@len + 16)
          write_tag_unchecked(field_num, WIRE_VARINT)
          write_varint_unchecked(Protobuf.encode_zigzag64(value))
        end

        @[AlwaysInline]
        def write_fixed32_field(field_num : Int32, value : UInt32, emit_default : Bool = false) : Nil
          return if !emit_default && value == 0_u32
          ensure_capacity(@len + 10)
          write_tag_unchecked(field_num, WIRE_FIXED32)
          v = value
          Intrinsics.memcpy((@ptr + @len).as(Void*), pointerof(v).as(Void*), 4_u64, false)
          @len += 4
        end

        @[AlwaysInline]
        def write_fixed64_field(field_num : Int32, value : UInt64 | Int64, emit_default : Bool = false) : Nil
          v = value.to_u64!
          return if !emit_default && v == 0_u64
          ensure_capacity(@len + 14)
          write_tag_unchecked(field_num, WIRE_FIXED64)
          Intrinsics.memcpy((@ptr + @len).as(Void*), pointerof(v).as(Void*), 8_u64, false)
          @len += 8
        end

        @[AlwaysInline]
        def write_sfixed32_field(field_num : Int32, value : Int32, emit_default : Bool = false) : Nil
          return if !emit_default && value == 0
          ensure_capacity(@len + 10)
          write_tag_unchecked(field_num, WIRE_FIXED32)
          v = value
          Intrinsics.memcpy((@ptr + @len).as(Void*), pointerof(v).as(Void*), 4_u64, false)
          @len += 4
        end

        @[AlwaysInline]
        def write_sfixed64_field(field_num : Int32, value : Int64, emit_default : Bool = false) : Nil
          return if !emit_default && value == 0_i64
          ensure_capacity(@len + 14)
          write_tag_unchecked(field_num, WIRE_FIXED64)
          v = value
          Intrinsics.memcpy((@ptr + @len).as(Void*), pointerof(v).as(Void*), 8_u64, false)
          @len += 8
        end

        @[AlwaysInline]
        def write_float_field(field_num : Int32, value : Float32, emit_default : Bool = false) : Nil
          bits = value.unsafe_as(UInt32)
          return if !emit_default && value == 0.0_f32
          ensure_capacity(@len + 10)
          write_tag_unchecked(field_num, WIRE_FIXED32)
          Intrinsics.memcpy((@ptr + @len).as(Void*), pointerof(bits).as(Void*), 4_u64, false)
          @len += 4
        end

        @[AlwaysInline]
        def write_double_field(field_num : Int32, value : Float64, emit_default : Bool = false) : Nil
          return if !emit_default && value == 0.0_f64
          bits = value.unsafe_as(UInt64)
          ensure_capacity(@len + 14)
          write_tag_unchecked(field_num, WIRE_FIXED64)
          Intrinsics.memcpy((@ptr + @len).as(Void*), pointerof(bits).as(Void*), 8_u64, false)
          @len += 8
        end

        @[AlwaysInline]
        def write_bytes_field(field_num : Int32, bytes : Bytes, emit_empty : Bool = false) : Nil
          n = bytes.size
          return if !emit_empty && n == 0
          ensure_capacity(@len + 15 + n)
          write_tag_unchecked(field_num, WIRE_LEN)
          write_varint_unchecked(n.to_u64)
          if n > 0
            Intrinsics.memcpy((@ptr + @len).as(Void*), bytes.to_unsafe.as(Void*), n.to_u64, false)
            @len += n
          end
        end

        @[AlwaysInline]
        def write_bytes_ptr_field(field_num : Int32, src : Pointer(UInt8), n : Int32, emit_empty : Bool = false) : Nil
          return if !emit_empty && n == 0
          ensure_capacity(@len + 15 + n)
          write_tag_unchecked(field_num, WIRE_LEN)
          write_varint_unchecked(n.to_u64)
          if n > 0
            Intrinsics.memcpy((@ptr + @len).as(Void*), src.as(Void*), n.to_u64, false)
            @len += n
          end
        end

        @[AlwaysInline]
        def write_string_field(field_num : Int32, str : String, emit_empty : Bool = false) : Nil
          write_bytes_ptr_field(field_num, str.to_unsafe, str.bytesize, emit_empty)
        end

        @[AlwaysInline]
        def write_empty_message_field(field_num : Int32) : Nil
          ensure_capacity(@len + 8)
          write_tag_unchecked(field_num, WIRE_LEN)
          @ptr[@len] = 0_u8
          @len += 1
        end

        @[AlwaysInline]
        def write_message_field(field_num : Int32, msg_bytes : Bytes) : Nil
          write_bytes_field(field_num, msg_bytes, emit_empty: true)
        end

        @[AlwaysInline]
        def begin_message(field_num : Int32, reserve : Int32 = 1) : {Int32, Int32}
          ensure_capacity(@len + 8 + reserve)
          write_tag_unchecked(field_num, WIRE_LEN)
          len_pos = @len
          @len += reserve
          {len_pos, @len}
        end

        @[AlwaysInline]
        def end_message(len_pos : Int32, body_start : Int32, reserve : Int32 = 1) : Nil
          body_len = @len - body_start
          if reserve == 1 && body_len < 0x80
            @ptr[len_pos] = body_len.to_u8
            return
          end
          if reserve == 2 && body_len >= 0x80 && body_len < 0x4000
            @ptr[len_pos] = ((body_len & 0x7F) | 0x80).to_u8
            @ptr[len_pos + 1] = (body_len >> 7).to_u8
            return
          end
          if reserve == 3 && body_len >= 0x4000 && body_len < 0x200000
            @ptr[len_pos] = ((body_len & 0x7F) | 0x80).to_u8
            @ptr[len_pos + 1] = (((body_len >> 7) & 0x7F) | 0x80).to_u8
            @ptr[len_pos + 2] = (body_len >> 14).to_u8
            return
          end
          finish_len_prefix_slow(len_pos, body_start, body_len, reserve)
        end

        @[NoInline]
        private def finish_len_prefix_slow(len_pos : Int32, body_start : Int32, body_len : Int32, reserve : Int32) : Nil
          actual_bytes = Protobuf.varint_size(body_len.to_u64)
          diff = actual_bytes - reserve
          if diff > 0
            ensure_capacity(@len + diff)
            Intrinsics.memmove((@ptr + body_start + diff).as(Void*), (@ptr + body_start).as(Void*), body_len.to_u64, false)
            @len += diff
          elsif diff < 0
            Intrinsics.memmove((@ptr + body_start + diff).as(Void*), (@ptr + body_start).as(Void*), body_len.to_u64, false)
            @len += diff
          end
          v = body_len.to_u64
          p = len_pos
          while v >= 0x80_u64
            @ptr[p] = ((v & 0x7F_u64) | 0x80_u64).to_u8
            v >>= 7
            p += 1
          end
          @ptr[p] = v.to_u8
        end

        @[AlwaysInline]
        def write_packed_int32_field(field_num : Int32, values : Indexable(Int32)) : Nil
          return if values.empty?
          len_pos, body_start = begin_message(field_num, 1)
          values.each { |v| write_varint(v.to_i64.unsafe_as(UInt64)) }
          end_message(len_pos, body_start, 1)
        end

        @[AlwaysInline]
        def write_packed_uint64_field(field_num : Int32, values : Indexable(UInt64)) : Nil
          return if values.empty?
          len_pos, body_start = begin_message(field_num, 1)
          values.each { |v| write_varint(v) }
          end_message(len_pos, body_start, 1)
        end

        @[AlwaysInline]
        def write_packed_fixed64_field(field_num : Int32, values : Indexable(UInt64)) : Nil
          return if values.empty?
          total = values.size * 8
          ensure_capacity(@len + 15 + total)
          write_tag(field_num, WIRE_LEN)
          write_varint(total.to_u64)
          values.each do |v|
            x = v
            Intrinsics.memcpy((@ptr + @len).as(Void*), pointerof(x).as(Void*), 8_u64, false)
            @len += 8
          end
        end

        @[AlwaysInline]
        def write_packed_double_field(field_num : Int32, values : Indexable(Float64)) : Nil
          return if values.empty?
          total = values.size * 8
          ensure_capacity(@len + 15 + total)
          write_tag(field_num, WIRE_LEN)
          write_varint(total.to_u64)
          values.each do |v|
            bits = v.unsafe_as(UInt64)
            Intrinsics.memcpy((@ptr + @len).as(Void*), pointerof(bits).as(Void*), 8_u64, false)
            @len += 8
          end
        end
      end

      # Lightweight 1-word handle to a stack- or scratch-resident `FastWriter`,
      # allowing zero-allocation recursive `encode_to(w : FastWriterRef)` methods.

      # :nodoc:
      struct FastWriterRef
        def initialize(@w : Pointer(FastWriter))
        end

        @[AlwaysInline]
        def len : Int32
          @w.value.len
        end

        @[AlwaysInline]
        def ptr : Pointer(UInt8)
          @w.value.ptr
        end

        @[AlwaysInline]
        def rewind(saved_len : Int32) : Nil
          @w.value.rewind(saved_len)
        end

        @[AlwaysInline]
        def ensure_capacity(needed : Int32) : Nil
          @w.value.ensure_capacity(needed)
        end

        @[AlwaysInline]
        def reserve_tail(n : Int32) : Pointer(UInt8)
          @w.value.reserve_tail(n)
        end

        @[AlwaysInline]
        def advance(n : Int32) : Nil
          @w.value.advance(n)
        end

        @[AlwaysInline]
        def write_byte(b : UInt8) : Nil
          @w.value.write_byte(b)
        end

        @[AlwaysInline]
        def write_raw_bytes(bytes : Bytes) : Nil
          @w.value.write_raw_bytes(bytes)
        end

        @[AlwaysInline]
        def write_raw_ptr(src : Pointer(UInt8), n : Int32) : Nil
          @w.value.write_raw_ptr(src, n)
        end

        @[AlwaysInline]
        def write_tag(field_num : Int32, wire_type : UInt8) : Nil
          @w.value.write_tag(field_num, wire_type)
        end

        @[AlwaysInline]
        def write_varint(value : UInt64) : Nil
          @w.value.write_varint(value)
        end

        @[AlwaysInline]
        def write_varint_field(field_num : Int32, value : Int64 | UInt64 | Int32 | UInt32, emit_default : Bool = false) : Nil
          @w.value.write_varint_field(field_num, value, emit_default)
        end

        @[AlwaysInline]
        def write_int32_field(field_num : Int32, value : Int32, emit_default : Bool = false) : Nil
          @w.value.write_int32_field(field_num, value, emit_default)
        end

        @[AlwaysInline]
        def write_int64_field(field_num : Int32, value : Int64, emit_default : Bool = false) : Nil
          @w.value.write_int64_field(field_num, value, emit_default)
        end

        @[AlwaysInline]
        def write_uint32_field(field_num : Int32, value : UInt32, emit_default : Bool = false) : Nil
          @w.value.write_uint32_field(field_num, value, emit_default)
        end

        @[AlwaysInline]
        def write_uint64_field(field_num : Int32, value : UInt64, emit_default : Bool = false) : Nil
          @w.value.write_uint64_field(field_num, value, emit_default)
        end

        @[AlwaysInline]
        def write_bool_field(field_num : Int32, value : Bool, emit_default : Bool = false) : Nil
          @w.value.write_bool_field(field_num, value, emit_default)
        end

        @[AlwaysInline]
        def write_sint32_field(field_num : Int32, value : Int32, emit_default : Bool = false) : Nil
          @w.value.write_sint32_field(field_num, value, emit_default)
        end

        @[AlwaysInline]
        def write_sint64_field(field_num : Int32, value : Int64, emit_default : Bool = false) : Nil
          @w.value.write_sint64_field(field_num, value, emit_default)
        end

        @[AlwaysInline]
        def write_fixed32_field(field_num : Int32, value : UInt32, emit_default : Bool = false) : Nil
          @w.value.write_fixed32_field(field_num, value, emit_default)
        end

        @[AlwaysInline]
        def write_fixed64_field(field_num : Int32, value : UInt64 | Int64, emit_default : Bool = false) : Nil
          @w.value.write_fixed64_field(field_num, value, emit_default)
        end

        @[AlwaysInline]
        def write_sfixed32_field(field_num : Int32, value : Int32, emit_default : Bool = false) : Nil
          @w.value.write_sfixed32_field(field_num, value, emit_default)
        end

        @[AlwaysInline]
        def write_sfixed64_field(field_num : Int32, value : Int64, emit_default : Bool = false) : Nil
          @w.value.write_sfixed64_field(field_num, value, emit_default)
        end

        @[AlwaysInline]
        def write_float_field(field_num : Int32, value : Float32, emit_default : Bool = false) : Nil
          @w.value.write_float_field(field_num, value, emit_default)
        end

        @[AlwaysInline]
        def write_double_field(field_num : Int32, value : Float64, emit_default : Bool = false) : Nil
          @w.value.write_double_field(field_num, value, emit_default)
        end

        @[AlwaysInline]
        def write_bytes_field(field_num : Int32, bytes : Bytes, emit_empty : Bool = false) : Nil
          @w.value.write_bytes_field(field_num, bytes, emit_empty)
        end

        @[AlwaysInline]
        def write_bytes_ptr_field(field_num : Int32, src : Pointer(UInt8), n : Int32, emit_empty : Bool = false) : Nil
          @w.value.write_bytes_ptr_field(field_num, src, n, emit_empty)
        end

        @[AlwaysInline]
        def write_string_field(field_num : Int32, str : String, emit_empty : Bool = false) : Nil
          @w.value.write_string_field(field_num, str, emit_empty)
        end

        @[AlwaysInline]
        def write_empty_message_field(field_num : Int32) : Nil
          @w.value.write_empty_message_field(field_num)
        end

        @[AlwaysInline]
        def write_message_field(field_num : Int32, msg_bytes : Bytes) : Nil
          @w.value.write_message_field(field_num, msg_bytes)
        end

        @[AlwaysInline]
        def write_packed_int32_field(field_num : Int32, values : Indexable(Int32)) : Nil
          @w.value.write_packed_int32_field(field_num, values)
        end

        @[AlwaysInline]
        def write_packed_uint64_field(field_num : Int32, values : Indexable(UInt64)) : Nil
          @w.value.write_packed_uint64_field(field_num, values)
        end

        @[AlwaysInline]
        def write_packed_fixed64_field(field_num : Int32, values : Indexable(UInt64)) : Nil
          @w.value.write_packed_fixed64_field(field_num, values)
        end

        @[AlwaysInline]
        def write_packed_double_field(field_num : Int32, values : Indexable(Float64)) : Nil
          @w.value.write_packed_double_field(field_num, values)
        end

        @[AlwaysInline]
        def write_message(field_num : Int32, reserve : Int32 = 1, &) : Nil
          len_pos, body_start = @w.value.begin_message(field_num, reserve)
          yield
          @w.value.end_message(len_pos, body_start, reserve)
        end

        @[AlwaysInline]
        def write_message_if_nonempty(field_num : Int32, reserve : Int32 = 1, &) : Nil
          saved = @w.value.len
          len_pos, body_start = @w.value.begin_message(field_num, reserve)
          yield
          if @w.value.len == body_start
            @w.value.rewind(saved)
          else
            @w.value.end_message(len_pos, body_start, reserve)
          end
        end
      end

      # Encodes a protobuf message using a 2 KiB stack buffer (spilling to off-GC
      # heap only if exceeded) and copies the result into one exact-sized `Bytes`.
      @[AlwaysInline]
      def self.encode_fast(& : FastWriterRef ->) : Bytes
        stack_buf = uninitialized StaticArray(UInt8, 2048)
        fw = FastWriter.new(stack_buf.to_unsafe, 2048, false)
        begin
          yield FastWriterRef.new(pointerof(fw))
          fw.to_gc_bytes
        ensure
          fw.free
        end
      end

      # Zero-allocation, zero-copy stack cursor over a raw protobuf byte slice.

      # :nodoc:
      struct SliceReader
        getter ptr : Pointer(UInt8)
        getter len : Int32
        property pos : Int32

        def initialize(bytes : Bytes)
          @ptr = bytes.to_unsafe
          @len = bytes.size
          @pos = 0
        end

        def initialize(@ptr : Pointer(UInt8), @len : Int32)
          @pos = 0
        end

        @[AlwaysInline]
        def remaining : Int32
          @len - @pos
        end

        @[AlwaysInline]
        def remaining? : Bool
          @pos < @len
        end

        @[AlwaysInline]
        def eof? : Bool
          @pos >= @len
        end

        @[AlwaysInline]
        def each_field(&) : Nil
          while @pos < @len
            tag = read_varint
            raw_field = tag >> 3
            if raw_field == 0_u64 || raw_field > Int32::MAX.to_u64
              raise Protobuf::Error.new("Invalid Protobuf field number: #{raw_field}")
            end
            field_num = raw_field.to_i32
            wire_type = (tag & 0x07_u64).to_u8
            unless wire_type == WIRE_VARINT || wire_type == WIRE_FIXED64 || wire_type == WIRE_LEN || wire_type == WIRE_FIXED32
              raise Protobuf::Error.new("Unknown Protobuf wire type: #{wire_type}")
            end
            yield field_num, wire_type
          end
        end

        # Yields every field, those of the numbers named here only with the wire type they are named
        # for: with another one they are unknown fields, as for other decoders, and yielded as
        # number 0 to be skipped.
        @[AlwaysInline]
        def each_field(*, len = {0}, varint = {0}, fixed64 = {0}, &) : Nil
          each_field do |field_num, wire_type|
            known = case wire_type
                    when WIRE_LEN     then len.includes?(field_num)
                    when WIRE_VARINT  then varint.includes?(field_num)
                    when WIRE_FIXED64 then fixed64.includes?(field_num)
                    else                   false
                    end
            yield (known ? field_num : 0), wire_type
          end
        end

        @[AlwaysInline]
        def read_varint : UInt64
          raise Protobuf::Error.new("Unexpected EOF in Protobuf varint") if @pos >= @len
          b0 = @ptr[@pos]
          @pos += 1
          return b0.to_u64 if (b0 & 0x80_u8) == 0_u8
          read_varint_slow(b0)
        end

        @[NoInline]
        private def read_varint_slow(b0 : UInt8) : UInt64
          res = (b0 & 0x7F_u8).to_u64
          shift = 7
          loop do
            raise Protobuf::Error.new("Unexpected EOF in Protobuf varint") if @pos >= @len
            b = @ptr[@pos]
            @pos += 1
            if shift == 63
              if (b & 0x80_u8) != 0_u8 || b > 1_u8
                raise Protobuf::Error.new("Protobuf varint overflow")
              end
            end
            res |= ((b & 0x7F_u8).to_u64 << shift)
            return res if (b & 0x80_u8) == 0_u8
            shift += 7
            raise Protobuf::Error.new("Protobuf varint overflow") if shift > 63
          end
        end

        @[AlwaysInline]
        def read_int32 : Int32
          read_varint.unsafe_as(Int64).to_i32!
        end

        @[AlwaysInline]
        def read_int64 : Int64
          read_varint.unsafe_as(Int64)
        end

        @[AlwaysInline]
        def read_uint32 : UInt32
          read_varint.to_u32!
        end

        @[AlwaysInline]
        def read_uint64 : UInt64
          read_varint
        end

        @[AlwaysInline]
        def read_bool : Bool
          read_varint != 0_u64
        end

        @[AlwaysInline]
        def read_sint32 : Int32
          Protobuf.decode_zigzag32(read_varint.to_u32!)
        end

        @[AlwaysInline]
        def read_sint64 : Int64
          Protobuf.decode_zigzag64(read_varint)
        end

        @[AlwaysInline]
        def read_fixed32 : UInt32
          raise Protobuf::Error.new("Unexpected EOF in Protobuf fixed32") if @pos + 4 > @len
          v = 0_u32
          Intrinsics.memcpy(pointerof(v).as(Void*), (@ptr + @pos).as(Void*), 4_u64, false)
          @pos += 4
          v
        end

        @[AlwaysInline]
        def read_fixed64 : UInt64
          raise Protobuf::Error.new("Unexpected EOF in Protobuf fixed64") if @pos + 8 > @len
          v = 0_u64
          Intrinsics.memcpy(pointerof(v).as(Void*), (@ptr + @pos).as(Void*), 8_u64, false)
          @pos += 8
          v
        end

        @[AlwaysInline]
        def read_sfixed32 : Int32
          read_fixed32.unsafe_as(Int32)
        end

        @[AlwaysInline]
        def read_sfixed64 : Int64
          read_fixed64.unsafe_as(Int64)
        end

        @[AlwaysInline]
        def read_float : Float32
          read_fixed32.unsafe_as(Float32)
        end

        @[AlwaysInline]
        def read_double : Float64
          read_fixed64.unsafe_as(Float64)
        end

        @[AlwaysInline]
        def read_slice : Bytes
          raw_len = read_varint
          rem = (@len - @pos).to_u64
          if raw_len > rem
            raise Protobuf::Error.new("Protobuf length-delimited field length #{raw_len} exceeds remaining #{rem} bytes")
          end
          sz = raw_len.to_i32
          return Bytes.empty if sz == 0
          slice = Bytes.new(@ptr + @pos, sz)
          @pos += sz
          slice
        end

        @[AlwaysInline]
        def read_sub_reader : SliceReader
          raw_len = read_varint
          rem = (@len - @pos).to_u64
          if raw_len > rem
            raise Protobuf::Error.new("Protobuf length-delimited field length #{raw_len} exceeds remaining #{rem} bytes")
          end
          sz = raw_len.to_i32
          sub = SliceReader.new(@ptr + @pos, sz)
          @pos += sz
          sub
        end

        @[AlwaysInline]
        def read_bytes : Bytes
          slice = read_slice
          return Bytes.empty if slice.empty?
          buf = Bytes.new(slice.size)
          Intrinsics.memcpy(buf.to_unsafe.as(Void*), slice.to_unsafe.as(Void*), slice.size.to_u64, false)
          buf
        end

        @[AlwaysInline]
        def read_string : String
          slice = read_slice
          slice.empty? ? "" : String.new(slice)
        end

        @[AlwaysInline]
        def read_packed_int32(wire_type : UInt8, dest : Array(Int32)) : Nil
          case wire_type
          when WIRE_VARINT
            dest << read_int32
          when WIRE_LEN
            sub = read_sub_reader
            while sub.remaining?
              dest << sub.read_int32
            end
          else
            skip(wire_type)
          end
        end

        def skip(wire_type : UInt8) : Nil
          case wire_type
          when WIRE_VARINT
            read_varint
          when WIRE_FIXED64
            raise Protobuf::Error.new("Unexpected EOF skipping Protobuf fixed64") if @pos + 8 > @len
            @pos += 8
          when WIRE_LEN
            raw_len = read_varint
            rem = (@len - @pos).to_u64
            if raw_len > rem
              raise Protobuf::Error.new("Protobuf length-delimited skip length #{raw_len} exceeds remaining #{rem} bytes")
            end
            @pos += raw_len.to_i32
          when WIRE_FIXED32
            raise Protobuf::Error.new("Unexpected EOF skipping Protobuf fixed32") if @pos + 4 > @len
            @pos += 4
          else
            raise Protobuf::Error.new("Unknown Protobuf wire type: #{wire_type}")
          end
        end
      end
    end

    # Discriminator for `FlightDescriptor` (`Unknown`, `Path`, or `Cmd`).
    enum DescriptorType : Int32
      Unknown = 0
      Path    = 1
      Cmd     = 2
    end

    # Result status returned by `CancelFlightInfoResult`.
    enum CancelStatus : Int32
      Unspecified    = 0
      Cancelled      = 1
      Cancelling     = 2
      NotCancellable = 3
    end

    # Official `Flight.proto` `FlightDescriptor` identifying a dataset by command (`Cmd`) or path (`Path`).
    #
    # ```
    # desc = Arrow::Flight::FlightDescriptor.for_command("SELECT 1")
    # path_desc = Arrow::Flight::FlightDescriptor.for_path(["catalog", "table"])
    # ```
    struct FlightDescriptor
      # Descriptor kind (`DescriptorType::Path` or `DescriptorType::Cmd`).
      getter type : DescriptorType
      # Opaque command bytes when `#type` is `DescriptorType::Cmd`.
      getter cmd : Bytes
      # Hierarchical path segments when `#type` is `DescriptorType::Path`.
      getter path : Array(String)

      # Builds a `DescriptorType::Cmd` `FlightDescriptor` from a command string.
      def self.for_command(sql_or_cmd : String) : FlightDescriptor
        new(DescriptorType::Cmd, sql_or_cmd.to_slice, [] of String)
      end

      # Builds a `DescriptorType::Path` `FlightDescriptor` from path segments.
      def self.for_path(path : Array(String)) : FlightDescriptor
        new(DescriptorType::Path, Bytes.empty, path)
      end

      # Creates a `FlightDescriptor` with explicit `type`, `cmd`, and `path`.
      def initialize(@type : DescriptorType = DescriptorType::Unknown, @cmd : Bytes = Bytes.empty, @path : Array(String) = [] of String)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_int32_field(1, @type.value)
        w.write_bytes_field(2, @cmd)
        @path.each { |p| w.write_string_field(3, p) }
      end

      # Serializes this `FlightDescriptor` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : FlightDescriptor
        t = DescriptorType::Unknown
        cmd = Bytes.empty
        path = [] of String
        r.each_field(len: {2, 3}, varint: {1}) do |fn, wt|
          case fn
          when 1 then t = DescriptorType.from_value?(r.read_int32) || DescriptorType::Unknown
          when 2 then cmd = r.read_bytes
          when 3 then path << r.read_string
          else        r.skip(wt)
          end
        end
        new(t, cmd, path)
      end

      # Decodes a `FlightDescriptor` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : FlightDescriptor
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Opaque server-issued token passed to `DoGet` to retrieve a specific stream of data.
    #
    # ```
    # ticket = Arrow::Flight::Ticket.new("partition-0")
    # decoded = Arrow::Flight::Ticket.from_proto(ticket.to_proto)
    # String.new(decoded.ticket) # => "partition-0"
    # ```
    struct Ticket
      # Opaque ticket byte payload.
      getter ticket : Bytes

      # Creates a `Ticket` wrapping raw `ticket` bytes.
      def initialize(@ticket : Bytes)
      end

      # Creates a `Ticket` from UTF-8 string `str`.
      def self.new(str : String)
        new(str.to_slice)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_bytes_field(1, @ticket)
      end

      # Serializes this `Ticket` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : Ticket
        t = Bytes.empty
        r.each_field(len: {1}) do |fn, wt|
          fn == 1 ? (t = r.read_bytes) : r.skip(wt)
        end
        new(t)
      end

      # Decodes a `Ticket` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : Ticket
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # URI endpoint location advertised inside a `FlightEndpoint`.
    struct Location
      # Endpoint URI (e.g. `"grpc://127.0.0.1:8815"` or `"grpc+tls://host:443"`).
      getter uri : String

      # Location of a server that wants clients to fetch data over the connection they already
      # have.
      REUSE_CONNECTION = "arrow-flight-reuse-connection://?"

      # Creates a `Location` for `uri`.
      def initialize(@uri : String)
      end

      # Creates the location that stands for the current connection.
      def self.reuse_connection : Location
        new(REUSE_CONNECTION)
      end

      # Returns `true` if this location stands for the current connection.
      def reuse_connection? : Bool
        @uri.starts_with?("arrow-flight-reuse-connection:")
      end

      # Returns `{host, port, tls?}` of a `grpc://`, `grpc+tcp://` or `grpc+tls://` location, or
      # `nil` if it is of another kind.
      def endpoint? : {String, Int32, Bool}?
        uri = URI.parse(@uri)
        tls = case uri.scheme
              when "grpc", "grpc+tcp" then false
              when "grpc+tls"         then true
              else                         return nil
              end
        host = uri.hostname
        return nil if host.nil? || host.empty?
        port = uri.port || (tls ? 443 : 80)
        1 <= port <= 65_535 ? {host, port, tls} : nil
      rescue URI::Error | OverflowError
        # `URI` overflows on long port numbers
        nil
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_string_field(1, @uri)
      end

      # Serializes this `Location` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : Location
        uri = ""
        r.each_field(len: {1}) do |fn, wt|
          fn == 1 ? (uri = r.read_string) : r.skip(wt)
        end
        new(uri)
      end

      # Decodes a `Location` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : Location
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Single readable partition of a `FlightInfo`, pairing a `Ticket` with zero or more `Location` URIs.
    struct FlightEndpoint
      # Ticket passed to `DoGet` to stream this partition.
      getter ticket : Ticket
      # Candidate server `Location` URIs serving `#ticket` (empty implies the current server).
      getter locations : Array(Location)
      # Optional UTC expiration timestamp after which `#ticket` may become invalid.
      getter expiration_time : Time?
      # Optional application-defined metadata bytes.
      getter app_metadata : Bytes

      # Creates a `FlightEndpoint` with `ticket` and optional `locations`, `expiration_time`, and `app_metadata`.
      def initialize(
        @ticket : Ticket,
        @locations : Array(Location) = [] of Location,
        @expiration_time : Time? = nil,
        @app_metadata : Bytes = Bytes.empty,
      )
      end

      # Returns `true` if `#ticket` may no longer be valid at `time`.
      def expired?(time : Time = Time.utc) : Bool
        expiration = @expiration_time
        !expiration.nil? && expiration <= time
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_message(1) { @ticket.encode_to(w) }
        @locations.each { |loc| w.write_message(2) { loc.encode_to(w) } }
        if exp = @expiration_time
          w.write_message(3) { Protobuf.encode_timestamp_to(exp, w) }
        end
        w.write_bytes_field(4, @app_metadata)
      end

      # Serializes this `FlightEndpoint` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : FlightEndpoint
        tk = Ticket.new(Bytes.empty)
        locs = [] of Location
        exp : Time? = nil
        meta = Bytes.empty
        r.each_field(len: {1, 2, 3, 4}) do |fn, wt|
          case fn
          when 1 then tk = Ticket.from_reader(r.read_sub_reader)
          when 2 then locs << Location.from_reader(r.read_sub_reader)
          when 3 then exp = Protobuf.decode_timestamp_from(r.read_sub_reader)
          when 4 then meta = r.read_bytes
          else        r.skip(wt)
          end
        end
        new(tk, locs, exp, meta)
      end

      # Decodes a `FlightEndpoint` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : FlightEndpoint
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Flight execution metadata returned by `GetFlightInfo` and `ListFlights`,
    # containing the Arrow IPC schema, descriptor, endpoints, and optional row/byte estimates.
    #
    # ```
    # info = client.get_flight_info(Arrow::Flight::FlightDescriptor.for_path(["events"]))
    # schema = Arrow::Flight::WireCodec.decode_schema(info.schema_bytes)
    # puts "#{schema.fields.size} fields across #{info.endpoints.size} endpoints"
    # ```
    struct FlightInfo
      # Encapsulated Arrow IPC Schema message bytes.
      getter schema_bytes : Bytes
      # `FlightDescriptor` associated with this flight.
      getter descriptor : FlightDescriptor
      # Readable `FlightEndpoint` partitions for fetching the flight's data.
      getter endpoints : Array(FlightEndpoint)
      # Estimated total row count across all endpoints (`-1` if unknown).
      getter total_records : Int64
      # Estimated total byte size across all endpoints (`-1` if unknown).
      getter total_bytes : Int64
      # Returns `true` if endpoints must be consumed in order to preserve row ordering.
      getter? ordered : Bool
      # Optional application-defined metadata bytes.
      getter app_metadata : Bytes

      # Creates a `FlightInfo` with `schema_bytes`, `descriptor`, `endpoints`, and optional size/ordering metadata.
      def initialize(
        @schema_bytes : Bytes,
        @descriptor : FlightDescriptor,
        @endpoints : Array(FlightEndpoint) = [] of FlightEndpoint,
        @total_records : Int64 = -1_i64,
        @total_bytes : Int64 = -1_i64,
        @ordered : Bool = false,
        @app_metadata : Bytes = Bytes.empty,
      )
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_bytes_field(1, @schema_bytes)
        w.write_message(2) { @descriptor.encode_to(w) }
        @endpoints.each { |ep| w.write_message(3) { ep.encode_to(w) } }
        # Per Flight.proto (proto3): 0 is omitted on the wire; -1 (unknown) is
        # explicitly encoded as a 10-byte two's-complement varint.
        w.write_int64_field(4, @total_records)
        w.write_int64_field(5, @total_bytes)
        w.write_bool_field(6, @ordered)
        w.write_bytes_field(7, @app_metadata)
      end

      # Serializes this `FlightInfo` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : FlightInfo
        sb = Bytes.empty
        desc = FlightDescriptor.new
        eps = [] of FlightEndpoint
        recs = 0_i64
        tb = 0_i64
        ord = false
        meta = Bytes.empty
        r.each_field(len: {1, 2, 3, 7}, varint: {4, 5, 6}) do |fn, wt|
          case fn
          when 1 then sb = r.read_bytes
          when 2 then desc = FlightDescriptor.from_reader(r.read_sub_reader)
          when 3 then eps << FlightEndpoint.from_reader(r.read_sub_reader)
          when 4 then recs = r.read_int64
          when 5 then tb = r.read_int64
          when 6 then ord = r.read_bool
          when 7 then meta = r.read_bytes
          else        r.skip(wt)
          end
        end
        new(sb, desc, eps, recs, tb, ord, meta)
      end

      # Decodes a `FlightInfo` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : FlightInfo
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Serialized Arrow IPC schema wrapper returned by `GetSchema`.
    struct SchemaResult
      # Encapsulated Arrow IPC Schema message bytes.
      getter schema : Bytes

      # Creates a `SchemaResult` wrapping `schema` IPC bytes.
      def initialize(@schema : Bytes = Bytes.empty)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_bytes_field(1, @schema)
      end

      # Serializes this `SchemaResult` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : SchemaResult
        s = Bytes.empty
        r.each_field(len: {1}) do |fn, wt|
          fn == 1 ? (s = r.read_bytes) : r.skip(wt)
        end
        new(s)
      end

      # Decodes a `SchemaResult` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : SchemaResult
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Client message sent during a Flight `Handshake` RPC.
    struct HandshakeRequest
      # Client-negotiated protocol version integer.
      getter protocol_version : UInt64
      # Opaque authentication or negotiation payload.
      getter payload : Bytes

      # Creates a `HandshakeRequest` with `protocol_version` and `payload`.
      def initialize(@protocol_version : UInt64 = 0_u64, @payload : Bytes = Bytes.empty)
      end

      # Leaves out the payload, which may be a credential.
      def inspect(io : IO) : Nil
        io << "HandshakeRequest(" << @payload.size << " bytes)"
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_uint64_field(1, @protocol_version)
        w.write_bytes_field(2, @payload)
      end

      # Serializes this `HandshakeRequest` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : HandshakeRequest
        ver = 0_u64
        payload = Bytes.empty
        r.each_field(len: {2}, varint: {1}) do |fn, wt|
          case fn
          when 1 then ver = r.read_uint64
          when 2 then payload = r.read_bytes
          else        r.skip(wt)
          end
        end
        new(ver, payload)
      end

      # Decodes a `HandshakeRequest` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : HandshakeRequest
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Server reply sent during a Flight `Handshake` RPC.
    struct HandshakeResponse
      # Server-selected protocol version integer.
      getter protocol_version : UInt64
      # Opaque handshake response payload (such as a session token).
      getter payload : Bytes

      # Creates a `HandshakeResponse` with `protocol_version` and `payload`.
      def initialize(@protocol_version : UInt64 = 0_u64, @payload : Bytes = Bytes.empty)
      end

      # Leaves out the payload, which may be a credential.
      def inspect(io : IO) : Nil
        io << "HandshakeResponse(" << @payload.size << " bytes)"
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_uint64_field(1, @protocol_version)
        w.write_bytes_field(2, @payload)
      end

      # Serializes this `HandshakeResponse` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : HandshakeResponse
        ver = 0_u64
        payload = Bytes.empty
        r.each_field(len: {2}, varint: {1}) do |fn, wt|
          case fn
          when 1 then ver = r.read_uint64
          when 2 then payload = r.read_bytes
          else        r.skip(wt)
          end
        end
        new(ver, payload)
      end

      # Decodes a `HandshakeResponse` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : HandshakeResponse
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Official `Flight.proto` `BasicAuth` (note: username = 2, password = 3).
    struct BasicAuth
      # Username credential (field 2).
      getter username : String
      # Password credential (field 3).
      getter password : String

      # Creates a `BasicAuth` payload with `username` and `password`.
      def initialize(@username : String = "", @password : String = "")
      end

      # Leaves out the password.
      def inspect(io : IO) : Nil
        io << "BasicAuth(@username=" << @username.inspect << ')'
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_string_field(2, @username)
        w.write_string_field(3, @password)
      end

      # Serializes this `BasicAuth` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : BasicAuth
        user = ""
        pass = ""
        r.each_field(len: {2, 3}) do |fn, wt|
          case fn
          when 2 then user = r.read_string
          when 3 then pass = r.read_string
          else        r.skip(wt)
          end
        end
        new(user, pass)
      end

      # Decodes a `BasicAuth` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : BasicAuth
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Describes a supported server action returned by `ListActions`.
    struct ActionType
      # Action name identifying the server handler.
      getter type : String
      # Human-readable description of the action.
      getter description : String

      # Creates an `ActionType` with `type` and `description`.
      def initialize(@type : String = "", @description : String = "")
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_string_field(1, @type)
        w.write_string_field(2, @description)
      end

      # Serializes this `ActionType` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : ActionType
        t = ""
        d = ""
        r.each_field(len: {1, 2}) do |fn, wt|
          case fn
          when 1 then t = r.read_string
          when 2 then d = r.read_string
          else        r.skip(wt)
          end
        end
        new(t, d)
      end

      # Decodes an `ActionType` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : ActionType
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Request payload for the `CancelFlightInfo` action.
    struct CancelFlightInfoRequest
      # `FlightInfo` describing the flight execution to cancel.
      getter info : FlightInfo

      # Creates a `CancelFlightInfoRequest` targeting `info`.
      def initialize(@info : FlightInfo)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_message(1) { @info.encode_to(w) }
      end

      # Serializes this `CancelFlightInfoRequest` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : CancelFlightInfoRequest
        info = FlightInfo.new(Bytes.empty, FlightDescriptor.new)
        r.each_field(len: {1}) do |fn, wt|
          fn == 1 ? (info = FlightInfo.from_reader(r.read_sub_reader)) : r.skip(wt)
        end
        new(info)
      end

      # Decodes a `CancelFlightInfoRequest` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : CancelFlightInfoRequest
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Result payload returned by the `CancelFlightInfo` action.
    struct CancelFlightInfoResult
      # Reported cancellation outcome.
      getter status : CancelStatus

      # Creates a `CancelFlightInfoResult` with `status`.
      def initialize(@status : CancelStatus = CancelStatus::Unspecified)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_int32_field(1, @status.value)
      end

      # Serializes this `CancelFlightInfoResult` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : CancelFlightInfoResult
        st = CancelStatus::Unspecified
        r.each_field(varint: {1}) do |fn, wt|
          fn == 1 ? (st = CancelStatus.from_value?(r.read_int32) || CancelStatus::Unspecified) : r.skip(wt)
        end
        new(st)
      end

      # Decodes a `CancelFlightInfoResult` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : CancelFlightInfoResult
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Request payload of the `RenewFlightEndpoint` action, asking the server to extend the
    # expiration time of an endpoint. The action's result is the renewed `FlightEndpoint`.
    struct RenewFlightEndpointRequest
      # `FlightEndpoint` whose expiration time should be extended.
      getter endpoint : FlightEndpoint

      # Creates a `RenewFlightEndpointRequest` for `endpoint`.
      def initialize(@endpoint : FlightEndpoint)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_message(1) { @endpoint.encode_to(w) }
      end

      # Serializes this `RenewFlightEndpointRequest` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : RenewFlightEndpointRequest
        endpoint = FlightEndpoint.new(Ticket.new(Bytes.empty))
        r.each_field(len: {1}) do |fn, wt|
          fn == 1 ? (endpoint = FlightEndpoint.from_reader(r.read_sub_reader)) : r.skip(wt)
        end
        new(endpoint)
      end

      # Decodes a `RenewFlightEndpointRequest` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : RenewFlightEndpointRequest
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Progress of a long-running query, returned by `PollFlightInfo`.
    struct PollInfo
      # Results available so far; `nil` if none are.
      getter info : FlightInfo?
      # Descriptor for the next `PollFlightInfo` call; `nil` once the query has completed.
      getter descriptor : FlightDescriptor?
      # Fraction completed, from 0.0 to 1.0, if known.
      getter progress : Float64?
      # Time after which the server may forget the query.
      getter expiration_time : Time?

      # Creates a `PollInfo`.
      def initialize(
        @info : FlightInfo? = nil,
        @descriptor : FlightDescriptor? = nil,
        @progress : Float64? = nil,
        @expiration_time : Time? = nil,
      )
      end

      # Returns `true` once the query has completed and `#info` is final.
      def complete? : Bool
        @descriptor.nil?
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        if info = @info
          w.write_message(1) { info.encode_to(w) }
        end
        if desc = @descriptor
          w.write_message(2) { desc.encode_to(w) }
        end
        if progress = @progress
          w.write_double_field(3, progress, true)
        end
        if exp = @expiration_time
          w.write_message(4) { Protobuf.encode_timestamp_to(exp, w) }
        end
      end

      # Serializes this `PollInfo` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : PollInfo
        info : FlightInfo? = nil
        desc : FlightDescriptor? = nil
        progress : Float64? = nil
        exp : Time? = nil
        r.each_field(len: {1, 2, 4}, fixed64: {3}) do |fn, wt|
          case fn
          when 1 then info = FlightInfo.from_reader(r.read_sub_reader)
          when 2 then desc = FlightDescriptor.from_reader(r.read_sub_reader)
          when 3 then progress = r.read_double
          when 4 then exp = Protobuf.decode_timestamp_from(r.read_sub_reader)
          else        r.skip(wt)
          end
        end
        new(info, desc, progress, exp)
      end

      # Decodes a `PollInfo` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : PollInfo
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Single Arrow IPC message frame exchanged during `DoGet`, `DoPut`, and `DoExchange`.
    struct FlightData
      # Optional `FlightDescriptor` (required on the first message of `DoPut`).
      getter descriptor : FlightDescriptor?
      # Raw Flatbuffer `Message` header bytes (Schema or RecordBatch).
      getter data_header : Bytes
      # Optional application-defined metadata bytes.
      getter app_metadata : Bytes
      # Concatenated 8-byte-aligned Arrow IPC body buffers (field 1000).
      getter data_body : Bytes

      # Creates a `FlightData` message frame.
      def initialize(
        @descriptor : FlightDescriptor? = nil,
        @data_header : Bytes = Bytes.empty,
        @app_metadata : Bytes = Bytes.empty,
        @data_body : Bytes = Bytes.empty,
      )
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        if d = @descriptor
          w.write_message(1) { d.encode_to(w) }
        end
        w.write_bytes_field(2, @data_header)
        w.write_bytes_field(3, @app_metadata)
        # Official Flight.proto specifies field 1000 for data_body (zero-copy friendly)
        w.write_bytes_field(1000, @data_body)
      end

      # Serializes this `FlightData` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : FlightData
        desc : FlightDescriptor? = nil
        hdr = Bytes.empty
        meta = Bytes.empty
        body = Bytes.empty
        r.each_field(len: {1, 2, 3, 1000}) do |fn, wt|
          case fn
          when    1 then desc = FlightDescriptor.from_reader(r.read_sub_reader)
          when    2 then hdr = r.read_bytes
          when    3 then meta = r.read_bytes
          when 1000 then body = r.read_bytes
          else           r.skip(wt)
          end
        end
        new(desc, hdr, meta, body)
      end

      # Decodes a `FlightData` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : FlightData
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Server acknowledgement payload returned during `DoPut`.
    struct PutResult
      # Optional application-defined metadata bytes returned by the server.
      getter app_metadata : Bytes

      # Creates a `PutResult` carrying `app_metadata`.
      def initialize(@app_metadata : Bytes = Bytes.empty)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_bytes_field(1, @app_metadata)
      end

      # Serializes this `PutResult` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : PutResult
        meta = Bytes.empty
        r.each_field(len: {1}) do |fn, wt|
          fn == 1 ? (meta = r.read_bytes) : r.skip(wt)
        end
        new(meta)
      end

      # Decodes a `PutResult` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : PutResult
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Opaque filter expression passed to `ListFlights`.
    struct Criteria
      # Opaque server-interpreted filter expression bytes.
      getter expression : Bytes

      # Creates a `Criteria` wrapping `expression`.
      def initialize(@expression : Bytes = Bytes.empty)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_bytes_field(1, @expression)
      end

      # Serializes this `Criteria` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : Criteria
        expr = Bytes.empty
        r.each_field(len: {1}) do |fn, wt|
          fn == 1 ? (expr = r.read_bytes) : r.skip(wt)
        end
        new(expr)
      end

      # Decodes a `Criteria` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : Criteria
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Action request (type name + opaque body) sent to `DoAction`.
    #
    # ```
    # action = Arrow::Flight::Action.new("ping", "hello".to_slice)
    # results = client.do_action(action)
    # ```
    struct Action
      # Action name identifying the server handler.
      getter type : String
      # Opaque action request body bytes.
      getter body : Bytes

      # Creates an `Action` with `type` and optional `body`.
      def initialize(@type : String, @body : Bytes = Bytes.empty)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_string_field(1, @type)
        w.write_bytes_field(2, @body)
      end

      # Serializes this `Action` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : Action
        t = ""
        b = Bytes.empty
        r.each_field(len: {1, 2}) do |fn, wt|
          case fn
          when 1 then t = r.read_string
          when 2 then b = r.read_bytes
          else        r.skip(wt)
          end
        end
        new(t, b)
      end

      # Decodes an `Action` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : Action
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Opaque result payload returned from `DoAction`.
    struct ActionResult
      # Opaque result body bytes.
      getter body : Bytes

      # Creates an `ActionResult` wrapping `body`.
      def initialize(@body : Bytes = Bytes.empty)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_bytes_field(1, @body)
      end

      # Serializes this `ActionResult` to Protobuf wire bytes.
      def to_proto : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : ActionResult
        b = Bytes.empty
        r.each_field(len: {1}) do |fn, wt|
          fn == 1 ? (b = r.read_bytes) : r.skip(wt)
        end
        new(b)
      end

      # Decodes an `ActionResult` from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : ActionResult
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end

    # Empty Protobuf message placeholder (`arrow.flight.protocol.Empty`).
    struct Empty
      # Creates an `Empty` message.
      def initialize
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
      end

      # Serializes this empty message to Protobuf wire bytes (`Bytes.empty`).
      def to_proto : Bytes
        Bytes.empty
      end

      # :nodoc:
      def self.from_reader(r : Protobuf::SliceReader) : Empty
        r.each_field { |_fn, wt| r.skip(wt) }
        new
      end

      # Decodes an `Empty` message from Protobuf wire `bytes`.
      def self.from_proto(bytes : Bytes) : Empty
        from_reader(Protobuf::SliceReader.new(bytes))
      end
    end
  end
end
