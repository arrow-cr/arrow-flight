require "compress/gzip"
require "socket"
require "querious-columnar"

module Querious
  module Flight
    # Pure-Crystal RFC 7540 HTTP/2 cleartext (h2c) + RFC 7541 HPACK + gRPC
    # length-prefixed wire framing used by `FlightServer` and `FlightClient`.
    module H2Grpc
      PREFACE = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_slice

      FRAME_DATA          = 0x0_u8
      FRAME_HEADERS       = 0x1_u8
      FRAME_PRIORITY      = 0x2_u8
      FRAME_RST_STREAM    = 0x3_u8
      FRAME_SETTINGS      = 0x4_u8
      FRAME_PING          = 0x6_u8
      FRAME_GOAWAY        = 0x7_u8
      FRAME_WINDOW_UPDATE = 0x8_u8
      FRAME_CONTINUATION  = 0x9_u8

      FLAG_END_STREAM  =  0x1_u8
      FLAG_ACK         =  0x1_u8
      FLAG_END_HEADERS =  0x4_u8
      FLAG_PADDED      =  0x8_u8
      FLAG_PRIORITY    = 0x20_u8

      SETTINGS_HEADER_TABLE_SIZE = 0x1_u16
      SETTINGS_INITIAL_WINDOW    = 0x4_u16
      MAX_DATA_CHUNK             =  16_384

      struct Frame
        getter type : UInt8
        getter flags : UInt8
        getter stream_id : UInt32
        getter payload : Bytes

        def initialize(@type : UInt8, @flags : UInt8, @stream_id : UInt32, @payload : Bytes)
        end

        def end_stream? : Bool
          (@flags & FLAG_END_STREAM) != 0_u8
        end

        def ack? : Bool
          (@flags & FLAG_ACK) != 0_u8
        end

        def end_headers? : Bool
          (@flags & FLAG_END_HEADERS) != 0_u8
        end

        def padded? : Bool
          (@flags & FLAG_PADDED) != 0_u8
        end

        def priority? : Bool
          (@flags & FLAG_PRIORITY) != 0_u8
        end
      end

      # RFC 7541 HPACK header block encoder/decoder supporting the full 61-entry
      # static table, Appendix B Huffman coding, and per-connection dynamic tables.
      module Hpack
        extend self

        # Complete RFC 7541 Appendix A Static Table (indices 1..61).
        STATIC_TABLE = {
           1 => {":authority", ""},
           2 => {":method", "GET"},
           3 => {":method", "POST"},
           4 => {":path", "/"},
           5 => {":path", "/index.html"},
           6 => {":scheme", "http"},
           7 => {":scheme", "https"},
           8 => {":status", "200"},
           9 => {":status", "204"},
          10 => {":status", "206"},
          11 => {":status", "304"},
          12 => {":status", "400"},
          13 => {":status", "404"},
          14 => {":status", "500"},
          15 => {"accept-charset", ""},
          16 => {"accept-encoding", "gzip, deflate"},
          17 => {"accept-language", ""},
          18 => {"accept-ranges", ""},
          19 => {"accept", ""},
          20 => {"access-control-allow-origin", ""},
          21 => {"age", ""},
          22 => {"allow", ""},
          23 => {"authorization", ""},
          24 => {"cache-control", ""},
          25 => {"content-disposition", ""},
          26 => {"content-encoding", ""},
          27 => {"content-language", ""},
          28 => {"content-length", ""},
          29 => {"content-location", ""},
          30 => {"content-range", ""},
          31 => {"content-type", ""},
          32 => {"cookie", ""},
          33 => {"date", ""},
          34 => {"etag", ""},
          35 => {"expect", ""},
          36 => {"expires", ""},
          37 => {"from", ""},
          38 => {"host", ""},
          39 => {"if-match", ""},
          40 => {"if-modified-since", ""},
          41 => {"if-none-match", ""},
          42 => {"if-range", ""},
          43 => {"if-unmodified-since", ""},
          44 => {"last-modified", ""},
          45 => {"link", ""},
          46 => {"location", ""},
          47 => {"max-forwards", ""},
          48 => {"proxy-authenticate", ""},
          49 => {"proxy-authorization", ""},
          50 => {"range", ""},
          51 => {"referer", ""},
          52 => {"refresh", ""},
          53 => {"retry-after", ""},
          54 => {"server", ""},
          55 => {"set-cookie", ""},
          56 => {"strict-transport-security", ""},
          57 => {"transfer-encoding", ""},
          58 => {"user-agent", ""},
          59 => {"vary", ""},
          60 => {"via", ""},
          61 => {"www-authenticate", ""},
        }

        # Complete RFC 7541 Appendix B Huffman decoder (and encoder).
        module Huffman
          extend self

          # Official 256-entry RFC 7541 Appendix B Huffman codes (LSB-aligned).
          CODES = StaticArray[
            0x1ff8_u32, 0x7fffd8_u32, 0xfffffe2_u32, 0xfffffe3_u32,      # 0..3
            0xfffffe4_u32, 0xfffffe5_u32, 0xfffffe6_u32, 0xfffffe7_u32,  # 4..7
            0xfffffe8_u32, 0xffffea_u32, 0x3ffffffc_u32, 0xfffffe9_u32,  # 8..11
            0xfffffea_u32, 0x3ffffffd_u32, 0xfffffeb_u32, 0xfffffec_u32, # 12..15
            0xfffffed_u32, 0xfffffee_u32, 0xfffffef_u32, 0xffffff0_u32,  # 16..19
            0xffffff1_u32, 0xffffff2_u32, 0x3ffffffe_u32, 0xffffff3_u32, # 20..23
            0xffffff4_u32, 0xffffff5_u32, 0xffffff6_u32, 0xffffff7_u32,  # 24..27
            0xffffff8_u32, 0xffffff9_u32, 0xffffffa_u32, 0xffffffb_u32,  # 28..31
            0x14_u32, 0x3f8_u32, 0x3f9_u32, 0xffa_u32,                   # 32..35
            0x1ff9_u32, 0x15_u32, 0xf8_u32, 0x7fa_u32,                   # 36..39
            0x3fa_u32, 0x3fb_u32, 0xf9_u32, 0x7fb_u32,                   # 40..43
            0xfa_u32, 0x16_u32, 0x17_u32, 0x18_u32,                      # 44..47
            0x0_u32, 0x1_u32, 0x2_u32, 0x19_u32,                         # 48..51
            0x1a_u32, 0x1b_u32, 0x1c_u32, 0x1d_u32,                      # 52..55
            0x1e_u32, 0x1f_u32, 0x5c_u32, 0xfb_u32,                      # 56..59
            0x7ffc_u32, 0x20_u32, 0xffb_u32, 0x3fc_u32,                  # 60..63
            0x1ffa_u32, 0x21_u32, 0x5d_u32, 0x5e_u32,                    # 64..67
            0x5f_u32, 0x60_u32, 0x61_u32, 0x62_u32,                      # 68..71
            0x63_u32, 0x64_u32, 0x65_u32, 0x66_u32,                      # 72..75
            0x67_u32, 0x68_u32, 0x69_u32, 0x6a_u32,                      # 76..79
            0x6b_u32, 0x6c_u32, 0x6d_u32, 0x6e_u32,                      # 80..83
            0x6f_u32, 0x70_u32, 0x71_u32, 0x72_u32,                      # 84..87
            0xfc_u32, 0x73_u32, 0xfd_u32, 0x1ffb_u32,                    # 88..91
            0x7fff0_u32, 0x1ffc_u32, 0x3ffc_u32, 0x22_u32,               # 92..95
            0x7ffd_u32, 0x3_u32, 0x23_u32, 0x4_u32,                      # 96..99
            0x24_u32, 0x5_u32, 0x25_u32, 0x26_u32,                       # 100..103
            0x27_u32, 0x6_u32, 0x74_u32, 0x75_u32,                       # 104..107
            0x28_u32, 0x29_u32, 0x2a_u32, 0x7_u32,                       # 108..111
            0x2b_u32, 0x76_u32, 0x2c_u32, 0x8_u32,                       # 112..115
            0x9_u32, 0x2d_u32, 0x77_u32, 0x78_u32,                       # 116..119
            0x79_u32, 0x7a_u32, 0x7b_u32, 0x7ffe_u32,                    # 120..123
            0x7fc_u32, 0x3ffd_u32, 0x1ffd_u32, 0xffffffc_u32,            # 124..127
            0xfffe6_u32, 0x3fffd2_u32, 0xfffe7_u32, 0xfffe8_u32,         # 128..131
            0x3fffd3_u32, 0x3fffd4_u32, 0x3fffd5_u32, 0x7fffd9_u32,      # 132..135
            0x3fffd6_u32, 0x7fffda_u32, 0x7fffdb_u32, 0x7fffdc_u32,      # 136..139
            0x7fffdd_u32, 0x7fffde_u32, 0xffffeb_u32, 0x7fffdf_u32,      # 140..143
            0xffffec_u32, 0xffffed_u32, 0x3fffd7_u32, 0x7fffe0_u32,      # 144..147
            0xffffee_u32, 0x7fffe1_u32, 0x7fffe2_u32, 0x7fffe3_u32,      # 148..151
            0x7fffe4_u32, 0x1fffdc_u32, 0x3fffd8_u32, 0x7fffe5_u32,      # 152..155
            0x3fffd9_u32, 0x7fffe6_u32, 0x7fffe7_u32, 0xffffef_u32,      # 156..159
            0x3fffda_u32, 0x1fffdd_u32, 0xfffe9_u32, 0x3fffdb_u32,       # 160..163
            0x3fffdc_u32, 0x7fffe8_u32, 0x7fffe9_u32, 0x1fffde_u32,      # 164..167
            0x7fffea_u32, 0x3fffdd_u32, 0x3fffde_u32, 0xfffff0_u32,      # 168..171
            0x1fffdf_u32, 0x3fffdf_u32, 0x7fffeb_u32, 0x7fffec_u32,      # 172..175
            0x1fffe0_u32, 0x1fffe1_u32, 0x3fffe0_u32, 0x1fffe2_u32,      # 176..179
            0x7fffed_u32, 0x3fffe1_u32, 0x7fffee_u32, 0x7fffef_u32,      # 180..183
            0xfffea_u32, 0x3fffe2_u32, 0x3fffe3_u32, 0x3fffe4_u32,       # 184..187
            0x7ffff0_u32, 0x3fffe5_u32, 0x3fffe6_u32, 0x7ffff1_u32,      # 188..191
            0x3ffffe0_u32, 0x3ffffe1_u32, 0xfffeb_u32, 0x7fff1_u32,      # 192..195
            0x3fffe7_u32, 0x7ffff2_u32, 0x3fffe8_u32, 0x1ffffec_u32,     # 196..199
            0x3ffffe2_u32, 0x3ffffe3_u32, 0x3ffffe4_u32, 0x7ffffde_u32,  # 200..203
            0x7ffffdf_u32, 0x3ffffe5_u32, 0xfffff1_u32, 0x1ffffed_u32,   # 204..207
            0x7fff2_u32, 0x1fffe3_u32, 0x3ffffe6_u32, 0x7ffffe0_u32,     # 208..211
            0x7ffffe1_u32, 0x3ffffe7_u32, 0x7ffffe2_u32, 0xfffff2_u32,   # 212..215
            0x1fffe4_u32, 0x1fffe5_u32, 0x3ffffe8_u32, 0x3ffffe9_u32,    # 216..219
            0xffffffd_u32, 0x7ffffe3_u32, 0x7ffffe4_u32, 0x7ffffe5_u32,  # 220..223
            0xfffec_u32, 0xfffff3_u32, 0xfffed_u32, 0x1fffe6_u32,        # 224..227
            0x3fffe9_u32, 0x1fffe7_u32, 0x1fffe8_u32, 0x7ffff3_u32,      # 228..231
            0x3fffea_u32, 0x3fffeb_u32, 0x1ffffee_u32, 0x1ffffef_u32,    # 232..235
            0xfffff4_u32, 0xfffff5_u32, 0x3ffffea_u32, 0x7ffff4_u32,     # 236..239
            0x3ffffeb_u32, 0x7ffffe6_u32, 0x3ffffec_u32, 0x3ffffed_u32,  # 240..243
            0x7ffffe7_u32, 0x7ffffe8_u32, 0x7ffffe9_u32, 0x7ffffea_u32,  # 244..247
            0x7ffffeb_u32, 0xffffffe_u32, 0x7ffffec_u32, 0x7ffffed_u32,  # 248..251
            0x7ffffee_u32, 0x7ffffef_u32, 0x7fffff0_u32, 0x3ffffee_u32,  # 252..255
          ]

          # Official 256-entry RFC 7541 Appendix B Huffman code lengths in bits.
          BIT_LENGTHS = StaticArray[
            13_u8, 23_u8, 28_u8, 28_u8, # 0..3
            28_u8, 28_u8, 28_u8, 28_u8, # 4..7
            28_u8, 24_u8, 30_u8, 28_u8, # 8..11
            28_u8, 30_u8, 28_u8, 28_u8, # 12..15
            28_u8, 28_u8, 28_u8, 28_u8, # 16..19
            28_u8, 28_u8, 30_u8, 28_u8, # 20..23
            28_u8, 28_u8, 28_u8, 28_u8, # 24..27
            28_u8, 28_u8, 28_u8, 28_u8, # 28..31
            6_u8, 10_u8, 10_u8, 12_u8,  # 32..35
            13_u8, 6_u8, 8_u8, 11_u8,   # 36..39
            10_u8, 10_u8, 8_u8, 11_u8,  # 40..43
            8_u8, 6_u8, 6_u8, 6_u8,     # 44..47
            5_u8, 5_u8, 5_u8, 6_u8,     # 48..51
            6_u8, 6_u8, 6_u8, 6_u8,     # 52..55
            6_u8, 6_u8, 7_u8, 8_u8,     # 56..59
            15_u8, 6_u8, 12_u8, 10_u8,  # 60..63
            13_u8, 6_u8, 7_u8, 7_u8,    # 64..67
            7_u8, 7_u8, 7_u8, 7_u8,     # 68..71
            7_u8, 7_u8, 7_u8, 7_u8,     # 72..75
            7_u8, 7_u8, 7_u8, 7_u8,     # 76..79
            7_u8, 7_u8, 7_u8, 7_u8,     # 80..83
            7_u8, 7_u8, 7_u8, 7_u8,     # 84..87
            8_u8, 7_u8, 8_u8, 13_u8,    # 88..91
            19_u8, 13_u8, 14_u8, 6_u8,  # 92..95
            15_u8, 5_u8, 6_u8, 5_u8,    # 96..99
            6_u8, 5_u8, 6_u8, 6_u8,     # 100..103
            6_u8, 5_u8, 7_u8, 7_u8,     # 104..107
            6_u8, 6_u8, 6_u8, 5_u8,     # 108..111
            6_u8, 7_u8, 6_u8, 5_u8,     # 112..115
            5_u8, 6_u8, 7_u8, 7_u8,     # 116..119
            7_u8, 7_u8, 7_u8, 15_u8,    # 120..123
            11_u8, 14_u8, 13_u8, 28_u8, # 124..127
            20_u8, 22_u8, 20_u8, 20_u8, # 128..131
            22_u8, 22_u8, 22_u8, 23_u8, # 132..135
            22_u8, 23_u8, 23_u8, 23_u8, # 136..139
            23_u8, 23_u8, 24_u8, 23_u8, # 140..143
            24_u8, 24_u8, 22_u8, 23_u8, # 144..147
            24_u8, 23_u8, 23_u8, 23_u8, # 148..151
            23_u8, 21_u8, 22_u8, 23_u8, # 152..155
            22_u8, 23_u8, 23_u8, 24_u8, # 156..159
            22_u8, 21_u8, 20_u8, 22_u8, # 160..163
            22_u8, 23_u8, 23_u8, 21_u8, # 164..167
            23_u8, 22_u8, 22_u8, 24_u8, # 168..171
            21_u8, 22_u8, 23_u8, 23_u8, # 172..175
            21_u8, 21_u8, 22_u8, 21_u8, # 176..179
            23_u8, 22_u8, 23_u8, 23_u8, # 180..183
            20_u8, 22_u8, 22_u8, 22_u8, # 184..187
            23_u8, 22_u8, 22_u8, 23_u8, # 188..191
            26_u8, 26_u8, 20_u8, 19_u8, # 192..195
            22_u8, 23_u8, 22_u8, 25_u8, # 196..199
            26_u8, 26_u8, 26_u8, 27_u8, # 200..203
            27_u8, 26_u8, 24_u8, 25_u8, # 204..207
            19_u8, 21_u8, 26_u8, 27_u8, # 208..211
            27_u8, 26_u8, 27_u8, 24_u8, # 212..215
            21_u8, 21_u8, 26_u8, 26_u8, # 216..219
            28_u8, 27_u8, 27_u8, 27_u8, # 220..223
            20_u8, 24_u8, 20_u8, 21_u8, # 224..227
            22_u8, 21_u8, 21_u8, 23_u8, # 228..231
            22_u8, 22_u8, 25_u8, 25_u8, # 232..235
            24_u8, 24_u8, 26_u8, 23_u8, # 236..239
            26_u8, 27_u8, 26_u8, 26_u8, # 240..243
            27_u8, 27_u8, 27_u8, 27_u8, # 244..247
            27_u8, 28_u8, 27_u8, 27_u8, # 248..251
            27_u8, 27_u8, 27_u8, 26_u8, # 252..255
          ]

          private struct TrieNode
            property left : Int32
            property right : Int32
            property sym : Int16

            def initialize(@left : Int32 = -1, @right : Int32 = -1, @sym : Int16 = -1_i16)
            end
          end

          private def build_trie : Array(TrieNode)
            nodes = [TrieNode.new]
            256.times do |sym|
              code = CODES[sym]
              bits = BIT_LENGTHS[sym].to_i32
              idx = 0
              (bits - 1).downto(0) do |shift|
                bit = (code >> shift) & 1_u32
                node = nodes[idx]
                next_idx = bit == 0_u32 ? node.left : node.right
                if next_idx == -1
                  next_idx = nodes.size
                  nodes << TrieNode.new
                  if bit == 0_u32
                    node.left = next_idx
                  else
                    node.right = next_idx
                  end
                  nodes[idx] = node
                end
                idx = next_idx
              end
              leaf = nodes[idx]
              leaf.sym = sym.to_i16
              nodes[idx] = leaf
            end
            nodes
          end

          TRIE = build_trie

          def decode(bytes : Bytes) : String
            return "" if bytes.empty?

            out = IO::Memory.new(bytes.size * 2)
            idx = 0
            pending_bits = 0
            all_ones = true

            bytes.each do |byte|
              7.downto(0) do |shift|
                bit = (byte >> shift) & 1_u8
                all_ones = false if bit == 0_u8
                pending_bits += 1

                node = TRIE[idx]
                next_idx = bit == 0_u8 ? node.left : node.right
                raise Error.new("Invalid HPACK Huffman code") if next_idx < 0

                next_node = TRIE[next_idx]
                if next_node.sym >= 0_i16
                  out.write_byte(next_node.sym.to_u8)
                  idx = 0
                  pending_bits = 0
                  all_ones = true
                else
                  idx = next_idx
                end
              end
            end

            if pending_bits > 0
              if pending_bits > 7 || !all_ones
                raise Error.new("Invalid HPACK Huffman EOS padding")
              end
            end

            out.to_s
          end

          def encode(str : String) : Bytes
            bytes = str.to_slice
            return Bytes.empty if bytes.empty?

            out = IO::Memory.new(bytes.size)
            acc = 0_u64
            nbits = 0

            bytes.each do |b|
              code = CODES[b].to_u64
              len = BIT_LENGTHS[b].to_i32
              acc = (acc << len) | code
              nbits += len
              while nbits >= 8
                nbits -= 8
                out.write_byte(((acc >> nbits) & 0xFF_u64).to_u8)
              end
            end

            if nbits > 0
              pad = 8 - nbits
              out.write_byte((((acc << pad) | ((1_u64 << pad) - 1_u64)) & 0xFF_u64).to_u8)
            end

            out.to_slice
          end
        end

        # Stateful per-connection RFC 7541 HPACK decoder maintaining the dynamic table.
        class Decoder
          getter max_table_size : Int32
          getter current_size : Int32
          getter dynamic_table : Deque({String, String})

          def initialize(@max_table_size : Int32 = 4096)
            @dynamic_table = Deque({String, String}).new
            @current_size = 0
          end

          def decode(bytes : Bytes) : Hash(String, String)
            result = {} of String => String
            io = IO::Memory.new(bytes, writable: false)
            while io.pos < bytes.size
              b = io.read_byte.not_nil!
              if (b & 0x80_u8) != 0_u8
                # Indexed Header Field (Section 6.1)
                idx = Hpack.read_int(io, b, 7)
                if pair = lookup(idx)
                  result[pair[0]] = pair[1]
                end
              elsif (b & 0x40_u8) != 0_u8
                # Literal Header Field with Incremental Indexing (Section 6.2.1)
                idx = Hpack.read_int(io, b, 6)
                name = idx == 0 ? Hpack.read_hpack_string(io) : (lookup(idx).try(&.[0]) || "")
                val = Hpack.read_hpack_string(io)
                unless name.empty?
                  insert(name, val)
                  result[name] = val
                end
              elsif (b & 0xE0_u8) == 0x20_u8
                # Dynamic Table Size Update (Section 6.3)
                new_size = Hpack.read_int(io, b, 5)
                update_max_table_size(new_size)
              else
                # Literal without Indexing (0x00, Section 6.2.2) or Never Indexed (0x10, Section 6.2.3)
                idx = Hpack.read_int(io, b, 4)
                name = idx == 0 ? Hpack.read_hpack_string(io) : (lookup(idx).try(&.[0]) || "")
                val = Hpack.read_hpack_string(io)
                result[name] = val unless name.empty?
              end
            end
            result
          end

          def lookup(index : Int32) : {String, String}?
            if pair = STATIC_TABLE[index]?
              pair
            elsif index > STATIC_TABLE.size
              @dynamic_table[index - STATIC_TABLE.size - 1]?
            else
              nil
            end
          end

          def insert(name : String, value : String) : Nil
            entry_sz = name.bytesize + value.bytesize + 32
            if entry_sz > @max_table_size
              @dynamic_table.clear
              @current_size = 0
              return
            end

            while @current_size + entry_sz > @max_table_size && !@dynamic_table.empty?
              evicted_name, evicted_val = @dynamic_table.pop
              @current_size -= (evicted_name.bytesize + evicted_val.bytesize + 32)
            end

            @dynamic_table.unshift({name, value})
            @current_size += entry_sz
          end

          def update_max_table_size(new_size : Int32) : Nil
            @max_table_size = new_size
            while @current_size > @max_table_size && !@dynamic_table.empty?
              evicted_name, evicted_val = @dynamic_table.pop
              @current_size -= (evicted_name.bytesize + evicted_val.bytesize + 32)
            end
          end
        end

        def encode_headers(headers : Array({String, String})) : Bytes
          io = IO::Memory.new
          headers.each do |name, value|
            # Literal Header Field without Indexing - New Name (0x00 prefix)
            io.write_byte(0x00_u8)
            write_hpack_string(io, name)
            write_hpack_string(io, value)
          end
          io.to_slice
        end

        def decode_headers(bytes : Bytes) : Hash(String, String)
          Decoder.new.decode(bytes)
        end

        def read_hpack_string(io : IO) : String
          first = io.read_byte || raise Error.new("Unexpected EOF in HPACK string")
          huffman = (first & 0x80_u8) != 0_u8
          len = read_int(io, first, 7)
          return "" if len == 0
          buf = Bytes.new(len)
          io.read_fully(buf)
          huffman ? Huffman.decode(buf) : String.new(buf)
        end

        def read_int(io : IO, first : UInt8, prefix_bits : Int32) : Int32
          max_prefix = (1 << prefix_bits) - 1
          val = (first & max_prefix.to_u8).to_i32
          return val if val < max_prefix

          m = 0
          loop do
            b = io.read_byte || raise Error.new("Unexpected EOF in HPACK integer")
            val += ((b & 0x7F_u8).to_i32 << m)
            break if (b & 0x80_u8) == 0_u8
            m += 7
          end
          val
        end

        private def write_hpack_string(io : IO, str : String) : Nil
          bytes = str.to_slice
          write_int(io, bytes.size, 7, 0x00_u8)
          io.write(bytes) if bytes.size > 0
        end

        private def write_int(io : IO, value : Int32, prefix_bits : Int32, mask : UInt8) : Nil
          max_prefix = (1 << prefix_bits) - 1
          if value < max_prefix
            io.write_byte(mask | value.to_u8)
          else
            io.write_byte(mask | max_prefix.to_u8)
            rem = value - max_prefix
            while rem >= 128
              io.write_byte(((rem & 0x7F) | 0x80).to_u8)
              rem >>= 7
            end
            io.write_byte(rem.to_u8)
          end
        end
      end

      # Strips optional `FLAG_PADDED` (pad length + trailing padding) and
      # `FLAG_PRIORITY` (5-byte stream dependency + weight) from a HEADERS frame.
      def self.strip_headers_payload(frame : Frame) : Bytes
        payload = frame.payload
        offset = 0
        pad_len = 0

        if frame.padded?
          raise Error.new("Malformed PADDED HEADERS frame: empty payload") if payload.size < 1
          pad_len = payload[0].to_i32
          offset += 1
        end

        if frame.priority?
          raise Error.new("Malformed PRIORITY HEADERS frame: truncated priority fields") if payload.size - offset < 5
          offset += 5
        end

        end_pos = payload.size - pad_len
        raise Error.new("Malformed PADDED HEADERS frame: padding exceeds payload") if end_pos < offset

        payload[offset, end_pos - offset]
      end

      # Strips optional `FLAG_PADDED` (pad length + trailing padding) from a DATA frame.
      def self.strip_data_payload(frame : Frame) : Bytes
        payload = frame.payload
        return payload unless frame.padded?

        raise Error.new("Malformed PADDED DATA frame: empty payload") if payload.size < 1
        pad_len = payload[0].to_i32
        end_pos = payload.size - pad_len
        raise Error.new("Malformed PADDED DATA frame: padding exceeds payload") if end_pos < 1

        payload[1, end_pos - 1]
      end

      def self.write_frame(io : IO, type : UInt8, flags : UInt8, stream_id : UInt32, payload : Bytes) : Nil
        len = payload.size
        hdr = StaticArray(UInt8, 9).new(0_u8)
        hdr[0] = ((len >> 16) & 0xFF).to_u8
        hdr[1] = ((len >> 8) & 0xFF).to_u8
        hdr[2] = (len & 0xFF).to_u8
        hdr[3] = type
        hdr[4] = flags
        sid = stream_id & 0x7FFF_FFFF_u32
        hdr[5] = ((sid >> 24) & 0xFF).to_u8
        hdr[6] = ((sid >> 16) & 0xFF).to_u8
        hdr[7] = ((sid >> 8) & 0xFF).to_u8
        hdr[8] = (sid & 0xFF).to_u8
        io.write(hdr.to_slice)
        io.write(payload) if len > 0
        io.flush
      end

      def self.read_frame(io : IO) : Frame?
        hdr = uninitialized UInt8[9]
        n = io.read(hdr.to_slice)
        return nil if n == 0
        io.read_fully(hdr.to_slice[n..]) if n < 9

        len = (hdr[0].to_i32 << 16) | (hdr[1].to_i32 << 8) | hdr[2].to_i32
        type = hdr[3]
        flags = hdr[4]
        sid = ((hdr[5].to_u32 & 0x7F_u32) << 24) | (hdr[6].to_u32 << 16) | (hdr[7].to_u32 << 8) | hdr[8].to_u32

        payload = len > 0 ? Bytes.new(len) : Bytes.empty
        io.read_fully(payload) if len > 0
        Frame.new(type, flags, sid, payload)
      end

      def self.write_settings(
        io : IO,
        initial_window : UInt32 = 16_777_216_u32,
        header_table_size : UInt32 = 4096_u32,
      ) : Nil
        buf = IO::Memory.new(12)
        buf.write_bytes(SETTINGS_HEADER_TABLE_SIZE, IO::ByteFormat::BigEndian)
        buf.write_bytes(header_table_size, IO::ByteFormat::BigEndian)
        # Large initial window size (16 MiB) for high-throughput columnar streams
        buf.write_bytes(SETTINGS_INITIAL_WINDOW, IO::ByteFormat::BigEndian)
        buf.write_bytes(initial_window, IO::ByteFormat::BigEndian)
        write_frame(io, FRAME_SETTINGS, 0_u8, 0_u32, buf.to_slice)
      end

      def self.write_settings_ack(io : IO) : Nil
        write_frame(io, FRAME_SETTINGS, FLAG_ACK, 0_u32, Bytes.empty)
      end

      def self.write_window_update(io : IO, stream_id : UInt32, increment : UInt32) : Nil
        buf = IO::Memory.new(4)
        buf.write_bytes(increment & 0x7FFF_FFFF_u32, IO::ByteFormat::BigEndian)
        write_frame(io, FRAME_WINDOW_UPDATE, 0_u8, stream_id, buf.to_slice)
      end

      # Encodes a Protobuf payload into a 5-byte gRPC length-prefixed frame
      # and writes it as one or more HTTP/2 DATA frames.
      def self.write_grpc_message(
        io : IO,
        stream_id : UInt32,
        proto_bytes : Bytes,
        end_stream : Bool = false,
      ) : Nil
        framed = Bytes.new(5 + proto_bytes.size)
        framed[0] = 0_u8 # compressed = false
        IO::ByteFormat::BigEndian.encode(proto_bytes.size.to_u32, framed[1, 4])
        proto_bytes.copy_to(framed + 5) if proto_bytes.size > 0

        offset = 0
        while offset < framed.size
          chunk_len = Math.min(MAX_DATA_CHUNK, framed.size - offset)
          is_last = (offset + chunk_len) == framed.size
          flags = (end_stream && is_last) ? FLAG_END_STREAM : 0_u8
          write_frame(io, FRAME_DATA, flags, stream_id, framed[offset, chunk_len])
          offset += chunk_len
        end
      end

      # Extracts complete 5-byte length-prefixed gRPC messages from an accumulating buffer,
      # optionally decompressing gzip-encoded payloads when `gzip: true`.
      class GrpcMessageDecoder
        property? gzip : Bool

        @buf = IO::Memory.new
        @read_pos = 0

        def initialize(@gzip : Bool = false)
        end

        def push(chunk : Bytes) : Nil
          return if chunk.empty?
          @buf.seek(0, IO::Seek::End)
          @buf.write(chunk)
        end

        def each_message(&) : Nil
          loop do
            available = @buf.size - @read_pos
            break if available < 5

            raw = @buf.to_slice
            compressed = raw[@read_pos]
            msg_len = IO::ByteFormat::BigEndian.decode(UInt32, raw[@read_pos + 1, 4]).to_i32
            break if available < 5 + msg_len

            payload = Bytes.new(msg_len)
            raw[@read_pos + 5, msg_len].copy_to(payload) if msg_len > 0
            @read_pos += 5 + msg_len

            if compressed == 1_u8
              raise UnsupportedError.new("Compressed gRPC message received without gzip encoding enabled") unless @gzip
              payload = Compress::Gzip::Reader.open(IO::Memory.new(payload, writable: false), &.getb_to_end)
            elsif compressed != 0_u8
              raise Error.new("Invalid gRPC compression flag: #{compressed}")
            end

            yield payload
          end

          # Compact buffer when fully consumed
          if @read_pos > 0 && @read_pos == @buf.size
            @buf.clear
            @read_pos = 0
          end
        end
      end
    end
  end
end
