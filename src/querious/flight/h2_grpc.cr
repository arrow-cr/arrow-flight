require "compress/gzip"
require "socket"
require "querious-columnar"

module Querious
  module Flight
    # Pure-Crystal RFC 7540 HTTP/2 (h2c & h2 over TLS) + RFC 7541 HPACK + gRPC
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

      SETTINGS_HEADER_TABLE_SIZE      = 0x1_u16
      SETTINGS_ENABLE_PUSH            = 0x2_u16
      SETTINGS_MAX_CONCURRENT_STREAMS = 0x3_u16
      SETTINGS_INITIAL_WINDOW         = 0x4_u16
      SETTINGS_MAX_FRAME_SIZE         = 0x5_u16
      SETTINGS_MAX_HEADER_LIST_SIZE   = 0x6_u16

      # RFC 7540 Section 7 error codes
      ERR_NO_ERROR           = 0x0_u32
      ERR_PROTOCOL_ERROR     = 0x1_u32
      ERR_INTERNAL_ERROR     = 0x2_u32
      ERR_FLOW_CONTROL_ERROR = 0x3_u32
      ERR_SETTINGS_TIMEOUT   = 0x4_u32
      ERR_STREAM_CLOSED      = 0x5_u32
      ERR_FRAME_SIZE_ERROR   = 0x6_u32
      ERR_REFUSED_STREAM     = 0x7_u32
      ERR_CANCEL             = 0x8_u32
      ERR_COMPRESSION_ERROR  = 0x9_u32
      ERR_ENHANCE_YOUR_CALM  = 0xb_u32

      MAX_DATA_CHUNK                 =          16_384
      MIN_MAX_FRAME_SIZE             =      16_384_u32
      MAX_MAX_FRAME_SIZE             =  16_777_215_u32
      DEFAULT_MAX_FRAME_SIZE         =   1_048_576_u32
      DEFAULT_MAX_CONCURRENT_STREAMS =         128_u32
      RFC_INITIAL_WINDOW_SIZE        =      65_535_i64
      MAX_WINDOW_SIZE                = 0x7FFF_FFFF_i64
      DEFAULT_LOCAL_WINDOW           =  16_777_216_u32
      DEFAULT_MAX_MESSAGE_BYTES      = 64 * 1024 * 1024
      DEFAULT_MAX_DECOMPRESSED_BYTES = 64 * 1024 * 1024

      class FrameSizeError < Error
      end

      class FlowControlError < Error
      end

      class ProtocolError < Error
      end

      # Native libzstd bindings for gRPC `zstd` message compression/decompression.
      @[Link("zstd", pkg_config: "libzstd")]
      lib LibZstd
        struct InBuffer
          src : Void*
          size : LibC::SizeT
          pos : LibC::SizeT
        end

        struct OutBuffer
          dst : Void*
          size : LibC::SizeT
          pos : LibC::SizeT
        end

        fun compress = ZSTD_compress(
          dst : Void*,
          dst_capacity : LibC::SizeT,
          src : Void*,
          src_size : LibC::SizeT,
          compression_level : LibC::Int,
        ) : LibC::SizeT
        fun compress_bound = ZSTD_compressBound(src_size : LibC::SizeT) : LibC::SizeT
        fun is_error = ZSTD_isError(code : LibC::SizeT) : LibC::UInt
        fun get_error_name = ZSTD_getErrorName(code : LibC::SizeT) : LibC::Char*
        fun create_dstream = ZSTD_createDStream : Void*
        fun free_dstream = ZSTD_freeDStream(zds : Void*) : LibC::SizeT
        fun init_dstream = ZSTD_initDStream(zds : Void*) : LibC::SizeT
        fun decompress_stream = ZSTD_decompressStream(
          zds : Void*,
          output : Void*,
          input : Void*,
        ) : LibC::SizeT
        fun get_frame_content_size = ZSTD_getFrameContentSize(src : Void*, src_size : LibC::SizeT) : UInt64
      end

      # Bounded Zstd compression/decompression helper preventing decompression bombs.
      module Zstd
        extend self

        CONTENTSIZE_UNKNOWN = UInt64::MAX
        CONTENTSIZE_ERROR   = UInt64::MAX - 1_u64

        def compress(src : Bytes, level : Int32 = 3) : Bytes
          bound = LibZstd.compress_bound(src.size.to_u64).to_i32
          dst = Bytes.new(bound)
          res = LibZstd.compress(
            dst.to_unsafe.as(Void*),
            dst.size.to_u64,
            src.to_unsafe.as(Void*),
            src.size.to_u64,
            level
          )
          if LibZstd.is_error(res) != 0
            msg = String.new(LibZstd.get_error_name(res))
            raise Error.new("Zstd compression failed: #{msg}")
          end
          dst[0, res.to_i32]
        end

        def decompress(src : Bytes, max_decompressed_bytes : Int32 = DEFAULT_MAX_DECOMPRESSED_BYTES) : Bytes
          return Bytes.empty if src.empty?

          # Fast-reject frames whose declared content size already exceeds limit.
          declared = LibZstd.get_frame_content_size(src.to_unsafe.as(Void*), src.size.to_u64)
          if declared == CONTENTSIZE_ERROR
            raise Error.new("Invalid zstd compressed frame header")
          elsif declared != CONTENTSIZE_UNKNOWN && declared > max_decompressed_bytes.to_u64
            raise Error.new(
              "Decompressed zstd gRPC payload size #{declared} exceeds max_decompressed_bytes #{max_decompressed_bytes}"
            )
          end

          dstream = LibZstd.create_dstream
          raise Error.new("Failed to create ZSTD_DStream") if dstream.null?
          begin
            init_rc = LibZstd.init_dstream(dstream)
            if LibZstd.is_error(init_rc) != 0
              raise Error.new("Zstd init failed: #{String.new(LibZstd.get_error_name(init_rc))}")
            end

            out_io = IO::Memory.new
            chunk = Bytes.new(16_384)
            in_buf = LibZstd::InBuffer.new(
              src: src.to_unsafe.as(Void*),
              size: LibC::SizeT.new(src.size),
              pos: LibC::SizeT.new(0),
            )
            total = 0_i64
            last_ret = LibC::SizeT.new(1)

            while in_buf.pos < in_buf.size
              out_buf = LibZstd::OutBuffer.new(
                dst: chunk.to_unsafe.as(Void*),
                size: LibC::SizeT.new(chunk.size),
                pos: LibC::SizeT.new(0),
              )
              ret = LibZstd.decompress_stream(dstream, pointerof(out_buf).as(Void*), pointerof(in_buf).as(Void*))
              if LibZstd.is_error(ret) != 0
                raise Error.new("Zstd decompression failed: #{String.new(LibZstd.get_error_name(ret))}")
              end
              last_ret = ret
              produced = out_buf.pos.to_i64
              if produced > 0
                total += produced
                if total > max_decompressed_bytes.to_i64
                  raise Error.new(
                    "Decompressed zstd gRPC payload exceeds max_decompressed_bytes (#{max_decompressed_bytes})"
                  )
                end
                out_io.write(chunk[0, produced.to_i32])
              end
            end

            # Drain any buffered output remaining inside the decoder state
            while last_ret > 0
              out_buf = LibZstd::OutBuffer.new(
                dst: chunk.to_unsafe.as(Void*),
                size: LibC::SizeT.new(chunk.size),
                pos: LibC::SizeT.new(0),
              )
              ret = LibZstd.decompress_stream(dstream, pointerof(out_buf).as(Void*), pointerof(in_buf).as(Void*))
              if LibZstd.is_error(ret) != 0
                raise Error.new("Zstd decompression failed: #{String.new(LibZstd.get_error_name(ret))}")
              end
              produced = out_buf.pos.to_i64
              if produced > 0
                total += produced
                if total > max_decompressed_bytes.to_i64
                  raise Error.new(
                    "Decompressed zstd gRPC payload exceeds max_decompressed_bytes (#{max_decompressed_bytes})"
                  )
                end
                out_io.write(chunk[0, produced.to_i32])
              else
                break if ret == last_ret
              end
              last_ret = ret
            end

            raise Error.new("Truncated zstd frame in gRPC message") if last_ret != 0

            out_io.to_slice
          ensure
            LibZstd.free_dstream(dstream)
          end
        end
      end

      # Bounded Gzip compression/decompression helper preventing zip bombs.
      module Gzip
        extend self

        def compress(src : Bytes) : Bytes
          io = IO::Memory.new
          Compress::Gzip::Writer.open(io) { |gz| gz.write(src) }
          io.to_slice
        end

        def decompress(src : Bytes, max_decompressed_bytes : Int32 = DEFAULT_MAX_DECOMPRESSED_BYTES) : Bytes
          out_io = IO::Memory.new
          buf = Bytes.new(16_384)
          total = 0_i64
          Compress::Gzip::Reader.open(IO::Memory.new(src, writable: false)) do |gz|
            loop do
              n = gz.read(buf)
              break if n == 0
              total += n.to_i64
              if total > max_decompressed_bytes.to_i64
                raise Error.new(
                  "Decompressed gzip gRPC payload exceeds max_decompressed_bytes (#{max_decompressed_bytes})"
                )
              end
              out_io.write(buf[0, n])
            end
          end
          out_io.to_slice
        end
      end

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
            result = Hash(String, String).new(initial_capacity: 8)
            ptr = bytes.to_unsafe
            total = bytes.size
            pos = 0
            while pos < total
              b = ptr[pos]
              pos += 1
              if (b & 0x80_u8) != 0_u8
                # Indexed Header Field (Section 6.1)
                idx, pos = Hpack.read_int_ptr(ptr, pos, total, b, 7)
                if pair = lookup(idx)
                  result[pair[0]] = pair[1]
                end
              elsif (b & 0x40_u8) != 0_u8
                # Literal Header Field with Incremental Indexing (Section 6.2.1)
                idx, pos = Hpack.read_int_ptr(ptr, pos, total, b, 6)
                name = if idx == 0
                         s, pos = Hpack.read_hpack_string_ptr(ptr, pos, total)
                         s
                       else
                         lookup(idx).try(&.[0]) || ""
                       end
                val, pos = Hpack.read_hpack_string_ptr(ptr, pos, total)
                unless name.empty?
                  insert(name, val)
                  result[name] = val
                end
              elsif (b & 0xE0_u8) == 0x20_u8
                # Dynamic Table Size Update (Section 6.3)
                new_size, pos = Hpack.read_int_ptr(ptr, pos, total, b, 5)
                update_max_table_size(new_size)
              else
                # Literal without Indexing (0x00, Section 6.2.2) or Never Indexed (0x10, Section 6.2.3)
                idx, pos = Hpack.read_int_ptr(ptr, pos, total, b, 4)
                name = if idx == 0
                         s, pos = Hpack.read_hpack_string_ptr(ptr, pos, total)
                         s
                       else
                         lookup(idx).try(&.[0]) || ""
                       end
                val, pos = Hpack.read_hpack_string_ptr(ptr, pos, total)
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
          io = IO::Memory.new(128)
          headers.each do |name, value|
            # Use RFC 7541 Appendix A Static Table indexed representations for hot gRPC headers
            if name == ":method" && value == "POST"
              io.write_byte(0x83_u8)
            elsif name == ":scheme" && value == "http"
              io.write_byte(0x86_u8)
            elsif name == ":scheme" && value == "https"
              io.write_byte(0x87_u8)
            elsif name == ":status" && value == "200"
              io.write_byte(0x88_u8)
            elsif name == ":path"
              # Literal without Indexing, static name index 4 (:path)
              io.write_byte(0x04_u8)
              write_hpack_string(io, value)
            elsif name == "content-type"
              # Literal without Indexing, static name index 31 (content-type)
              io.write_byte(0x0F_u8)
              io.write_byte(0x10_u8) # 31 - 15 = 16
              write_hpack_string(io, value)
            else
              # Literal Header Field without Indexing - New Name (0x00 prefix)
              io.write_byte(0x00_u8)
              write_hpack_string(io, name)
              write_hpack_string(io, value)
            end
          end
          io.to_slice
        end

        def decode_headers(bytes : Bytes) : Hash(String, String)
          Decoder.new.decode(bytes)
        end

        # Interns hot gRPC/Flight HPACK header names & values before allocating a `String`.
        private def intern_hpack_slice(ptr : Pointer(UInt8), len : Int32) : String?
          case len
          when 1
            return "0" if ptr[0] == '0'.ord.to_u8
          when 2
            return "te" if ptr[0] == 't'.ord.to_u8 && ptr[1] == 'e'.ord.to_u8
          when 5
            s = Slice.new(ptr, 5)
            return ":path" if s == ":path".to_slice
          when 8
            s = Slice.new(ptr, 8)
            return "trailers" if s == "trailers".to_slice
            return "identity" if s == "identity".to_slice
          when 11
            s = Slice.new(ptr, 11)
            return "grpc-status" if s == "grpc-status".to_slice
          when 13
            s = Slice.new(ptr, 13)
            return "grpc-encoding" if s == "grpc-encoding".to_slice
          when 16
            s = Slice.new(ptr, 16)
            return "application/grpc" if s == "application/grpc".to_slice
          when 42
            s = Slice.new(ptr, 42)
            return "/arrow.flight.protocol.FlightService/DoGet" if s == "/arrow.flight.protocol.FlightService/DoGet".to_slice
          when 46
            s = Slice.new(ptr, 46)
            return "/arrow.flight.protocol.FlightService/Handshake" if s == "/arrow.flight.protocol.FlightService/Handshake".to_slice
          when 50
            s = Slice.new(ptr, 50)
            return "/arrow.flight.protocol.FlightService/GetFlightInfo" if s == "/arrow.flight.protocol.FlightService/GetFlightInfo".to_slice
          end
          nil
        end

        def read_hpack_string_ptr(ptr : Pointer(UInt8), pos : Int32, total : Int32) : {String, Int32}
          raise Error.new("Unexpected EOF in HPACK string") if pos >= total
          first = ptr[pos]
          pos += 1
          huffman = (first & 0x80_u8) != 0_u8
          len, pos = read_int_ptr(ptr, pos, total, first, 7)
          return {"", pos} if len == 0
          raise Error.new("Unexpected EOF in HPACK string") if pos + len > total
          str = if huffman
                  Huffman.decode(Slice.new(ptr + pos, len))
                elsif interned = intern_hpack_slice(ptr + pos, len)
                  interned
                else
                  String.new(ptr + pos, len)
                end
          {str, pos + len}
        end

        def read_int_ptr(ptr : Pointer(UInt8), pos : Int32, total : Int32, first : UInt8, prefix_bits : Int32) : {Int32, Int32}
          max_prefix = (1 << prefix_bits) - 1
          val = (first & max_prefix.to_u8).to_i32
          return {val, pos} if val < max_prefix

          m = 0
          loop do
            raise Error.new("Unexpected EOF in HPACK integer") if pos >= total
            b = ptr[pos]
            pos += 1
            raise Error.new("HPACK integer overflow") if m > 28
            val += ((b & 0x7F_u8).to_i32 << m)
            break if (b & 0x80_u8) == 0_u8
            m += 7
          end
          {val, pos}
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
            raise Error.new("HPACK integer overflow") if m > 28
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

      def self.parse_settings(payload : Bytes) : Array({UInt16, UInt32})
        unless payload.size % 6 == 0
          raise FrameSizeError.new("SETTINGS payload size #{payload.size} is not a multiple of 6")
        end
        entries = Array({UInt16, UInt32}).new(payload.size // 6)
        pos = 0
        while pos < payload.size
          id = IO::ByteFormat::BigEndian.decode(UInt16, payload[pos, 2])
          val = IO::ByteFormat::BigEndian.decode(UInt32, payload[pos + 2, 4])
          entries << {id, val}
          pos += 6
        end
        entries
      end

      def self.parse_window_update(payload : Bytes) : UInt32
        unless payload.size == 4
          raise FrameSizeError.new("WINDOW_UPDATE payload size must be 4, got #{payload.size}")
        end
        IO::ByteFormat::BigEndian.decode(UInt32, payload) & 0x7FFF_FFFF_u32
      end

      def self.parse_rst_stream(payload : Bytes) : UInt32
        unless payload.size == 4
          raise FrameSizeError.new("RST_STREAM payload size must be 4, got #{payload.size}")
        end
        IO::ByteFormat::BigEndian.decode(UInt32, payload)
      end

      def self.write_frame_unflushed(io : IO, type : UInt8, flags : UInt8, stream_id : UInt32, payload : Bytes) : Nil
        len = payload.size
        hdr = uninitialized UInt8[9]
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
      end

      def self.write_frame_two_parts_unflushed(
        io : IO,
        type : UInt8,
        flags : UInt8,
        stream_id : UInt32,
        part1 : Bytes,
        part2 : Bytes,
      ) : Nil
        len = part1.size + part2.size
        hdr = uninitialized UInt8[9]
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
        io.write(part1) unless part1.empty?
        io.write(part2) unless part2.empty?
      end

      def self.write_frame(io : IO, type : UInt8, flags : UInt8, stream_id : UInt32, payload : Bytes) : Nil
        write_frame_unflushed(io, type, flags, stream_id, payload)
        io.flush
      end

      def self.read_frame(io : IO, max_frame_size : Int32 = MAX_MAX_FRAME_SIZE.to_i32) : Frame?
        hdr = uninitialized UInt8[9]
        n = io.read(hdr.to_slice)
        return nil if n == 0
        io.read_fully(hdr.to_slice[n..]) if n < 9

        len = (hdr[0].to_i32 << 16) | (hdr[1].to_i32 << 8) | hdr[2].to_i32
        if len > max_frame_size
          raise FrameSizeError.new("HTTP/2 frame length #{len} exceeds SETTINGS_MAX_FRAME_SIZE (#{max_frame_size})")
        end
        type = hdr[3]
        flags = hdr[4]
        sid = ((hdr[5].to_u32 & 0x7F_u32) << 24) | (hdr[6].to_u32 << 16) | (hdr[7].to_u32 << 8) | hdr[8].to_u32

        payload = len > 0 ? Bytes.new(len) : Bytes.empty
        io.read_fully(payload) if len > 0
        Frame.new(type, flags, sid, payload)
      end

      # Zero-allocation frame reader for connection loops that process frames synchronously:
      # reuses `scratch` when `len <= scratch.size`, allocating only for larger payloads.
      def self.read_frame_into(io : IO, scratch : Bytes, max_frame_size : Int32 = MAX_MAX_FRAME_SIZE.to_i32) : Frame?
        hdr = uninitialized UInt8[9]
        n = io.read(hdr.to_slice)
        return nil if n == 0
        io.read_fully(hdr.to_slice[n..]) if n < 9

        len = (hdr[0].to_i32 << 16) | (hdr[1].to_i32 << 8) | hdr[2].to_i32
        if len > max_frame_size
          raise FrameSizeError.new("HTTP/2 frame length #{len} exceeds SETTINGS_MAX_FRAME_SIZE (#{max_frame_size})")
        end
        type = hdr[3]
        flags = hdr[4]
        sid = ((hdr[5].to_u32 & 0x7F_u32) << 24) | (hdr[6].to_u32 << 16) | (hdr[7].to_u32 << 8) | hdr[8].to_u32

        payload = if len == 0
                    Bytes.empty
                  elsif len <= scratch.size
                    scratch[0, len]
                  else
                    Bytes.new(len)
                  end
        io.read_fully(payload) if len > 0
        Frame.new(type, flags, sid, payload)
      end

      def self.write_settings(
        io : IO,
        initial_window : UInt32 = DEFAULT_LOCAL_WINDOW,
        header_table_size : UInt32 = 4096_u32,
        max_concurrent_streams : UInt32? = DEFAULT_MAX_CONCURRENT_STREAMS,
        max_frame_size : UInt32? = nil,
      ) : Nil
        buf = IO::Memory.new(24)
        buf.write_bytes(SETTINGS_HEADER_TABLE_SIZE, IO::ByteFormat::BigEndian)
        buf.write_bytes(header_table_size, IO::ByteFormat::BigEndian)
        if mcs = max_concurrent_streams
          buf.write_bytes(SETTINGS_MAX_CONCURRENT_STREAMS, IO::ByteFormat::BigEndian)
          buf.write_bytes(mcs, IO::ByteFormat::BigEndian)
        end
        buf.write_bytes(SETTINGS_INITIAL_WINDOW, IO::ByteFormat::BigEndian)
        buf.write_bytes(initial_window, IO::ByteFormat::BigEndian)
        if mfs = max_frame_size
          clamped = mfs.clamp(MIN_MAX_FRAME_SIZE, MAX_MAX_FRAME_SIZE)
          buf.write_bytes(SETTINGS_MAX_FRAME_SIZE, IO::ByteFormat::BigEndian)
          buf.write_bytes(clamped, IO::ByteFormat::BigEndian)
        end
        write_frame(io, FRAME_SETTINGS, 0_u8, 0_u32, buf.to_slice)
      end

      def self.write_settings_ack(io : IO) : Nil
        write_frame(io, FRAME_SETTINGS, FLAG_ACK, 0_u32, Bytes.empty)
      end

      def self.write_window_update(io : IO, stream_id : UInt32, increment : UInt32) : Nil
        return if increment == 0_u32
        buf = uninitialized UInt8[4]
        IO::ByteFormat::BigEndian.encode(increment & 0x7FFF_FFFF_u32, buf.to_slice)
        write_frame(io, FRAME_WINDOW_UPDATE, 0_u8, stream_id, buf.to_slice)
      end

      # Sends an initial stream-0 connection `WINDOW_UPDATE` expanding the peer's
      # connection-level send window from RFC 7540's 65,535 default to `target_window`.
      def self.write_initial_conn_window_update(io : IO, target_window : UInt32 = DEFAULT_LOCAL_WINDOW) : Nil
        return if target_window <= RFC_INITIAL_WINDOW_SIZE.to_u32
        increment = target_window - RFC_INITIAL_WINDOW_SIZE.to_u32
        write_window_update(io, 0_u32, increment)
      end

      def self.write_rst_stream(io : IO, stream_id : UInt32, error_code : UInt32 = ERR_CANCEL) : Nil
        buf = uninitialized UInt8[4]
        IO::ByteFormat::BigEndian.encode(error_code, buf.to_slice)
        write_frame(io, FRAME_RST_STREAM, 0_u8, stream_id, buf.to_slice)
      end

      def self.write_goaway(
        io : IO,
        last_stream_id : UInt32 = 0_u32,
        error_code : UInt32 = ERR_NO_ERROR,
        debug : Bytes = Bytes.empty,
      ) : Nil
        buf = IO::Memory.new(8 + debug.size)
        buf.write_bytes(last_stream_id & 0x7FFF_FFFF_u32, IO::ByteFormat::BigEndian)
        buf.write_bytes(error_code, IO::ByteFormat::BigEndian)
        buf.write(debug) unless debug.empty?
        write_frame(io, FRAME_GOAWAY, 0_u8, 0_u32, buf.to_slice)
      end

      # Encodes a Protobuf payload into a 5-byte gRPC length-prefixed frame,
      # optionally compressing with `"gzip"` or `"zstd"`.
      def self.encode_grpc_message(proto_bytes : Bytes, compression : String? = nil) : Bytes
        compressed_flag = 0_u8
        body = case compression
               when "gzip"
                 compressed_flag = 1_u8
                 Gzip.compress(proto_bytes)
               when "zstd"
                 compressed_flag = 1_u8
                 Zstd.compress(proto_bytes)
               when nil, "", "identity"
                 proto_bytes
               else
                 raise UnsupportedError.new("Unsupported gRPC compression encoding: #{compression.inspect}")
               end

        framed = Bytes.new(5 + body.size)
        framed[0] = compressed_flag
        IO::ByteFormat::BigEndian.encode(body.size.to_u32, framed[1, 4])
        body.copy_to(framed + 5) if body.size > 0
        framed
      end

      # Encodes a Protobuf payload into a 5-byte gRPC length-prefixed frame
      # and writes it as one or more HTTP/2 DATA frames.
      def self.write_grpc_message(
        io : IO,
        stream_id : UInt32,
        proto_bytes : Bytes,
        end_stream : Bool = false,
        max_frame_size : Int32 = MAX_DATA_CHUNK,
        compression : String? = nil,
      ) : Nil
        framed = encode_grpc_message(proto_bytes, compression)
        chunk_cap = Math.max(1, max_frame_size)

        offset = 0
        while offset < framed.size
          chunk_len = Math.min(chunk_cap, framed.size - offset)
          is_last = (offset + chunk_len) == framed.size
          flags = (end_stream && is_last) ? FLAG_END_STREAM : 0_u8
          write_frame(io, FRAME_DATA, flags, stream_id, framed[offset, chunk_len])
          offset += chunk_len
        end
      end

      # Thread/fiber-safe RFC 7540 HTTP/2 connection writer enforcing both
      # connection-level and per-stream outbound flow-control windows and
      # `SETTINGS_MAX_FRAME_SIZE` without head-of-line blocking or frame interleaving.
      class ConnectionWriter
        getter write_timeout : Time::Span?

        @io : IO
        @write_mutex = Mutex.new
        @fc_mutex = Mutex.new
        @conn_send_window : Int64 = RFC_INITIAL_WINDOW_SIZE
        @peer_initial_window : Int64 = RFC_INITIAL_WINDOW_SIZE
        @peer_max_frame_size : Int32 = MIN_MAX_FRAME_SIZE.to_i32
        @peer_max_concurrent_streams : UInt32 = UInt32::MAX
        @stream_windows = {} of UInt32 => Int64
        @reset_streams = Set(UInt32).new
        @waiters = [] of Channel(Nil)
        @closed = Atomic(Bool).new(false)

        def initialize(@io : IO, @write_timeout : Time::Span? = nil)
        end

        def conn_send_window : Int64
          @fc_mutex.synchronize { @conn_send_window }
        end

        def peer_initial_window : Int64
          @fc_mutex.synchronize { @peer_initial_window }
        end

        def peer_max_frame_size : Int32
          @fc_mutex.synchronize { @peer_max_frame_size }
        end

        def peer_max_concurrent_streams : UInt32
          @fc_mutex.synchronize { @peer_max_concurrent_streams }
        end

        def stream_send_window(stream_id : UInt32) : Int64
          @fc_mutex.synchronize { @stream_windows[stream_id]? || @peer_initial_window }
        end

        def closed? : Bool
          @closed.get
        end

        def close : Nil
          return if @closed.swap(true)
          @fc_mutex.synchronize { wake_waiters_locked }
        end

        def register_stream(stream_id : UInt32) : Nil
          @fc_mutex.synchronize do
            @stream_windows[stream_id] ||= @peer_initial_window
            @reset_streams.delete(stream_id)
          end
        end

        def finish_stream(stream_id : UInt32) : Nil
          @fc_mutex.synchronize do
            @stream_windows.delete(stream_id)
            @reset_streams.delete(stream_id)
          end
        end

        def on_stream_reset(stream_id : UInt32) : Nil
          @fc_mutex.synchronize do
            @reset_streams.add(stream_id)
            @stream_windows.delete(stream_id)
            wake_waiters_locked
          end
        end

        def on_window_update(stream_id : UInt32, increment : UInt32) : Nil
          raise ProtocolError.new("WINDOW_UPDATE increment must be > 0") if increment == 0_u32
          @fc_mutex.synchronize do
            if stream_id == 0_u32
              new_win = @conn_send_window + increment.to_i64
              if new_win > MAX_WINDOW_SIZE
                raise FlowControlError.new("Connection send window overflow: #{new_win}")
              end
              @conn_send_window = new_win
            else
              cur = @stream_windows[stream_id]? || @peer_initial_window
              new_win = cur + increment.to_i64
              if new_win > MAX_WINDOW_SIZE
                raise FlowControlError.new("Stream #{stream_id} send window overflow: #{new_win}")
              end
              @stream_windows[stream_id] = new_win
            end
            wake_waiters_locked
          end
        end

        def on_peer_settings(entries : Array({UInt16, UInt32})) : Nil
          @fc_mutex.synchronize do
            entries.each do |id, val|
              case id
              when SETTINGS_INITIAL_WINDOW
                if val.to_i64 > MAX_WINDOW_SIZE
                  raise FlowControlError.new("SETTINGS_INITIAL_WINDOW_SIZE exceeds 2^31-1: #{val}")
                end
                delta = val.to_i64 - @peer_initial_window
                @peer_initial_window = val.to_i64
                @stream_windows.each_key do |sid|
                  updated = @stream_windows[sid] + delta
                  if updated > MAX_WINDOW_SIZE
                    raise FlowControlError.new("Stream #{sid} window overflow after SETTINGS update")
                  end
                  @stream_windows[sid] = updated
                end
              when SETTINGS_MAX_FRAME_SIZE
                if val < MIN_MAX_FRAME_SIZE || val > MAX_MAX_FRAME_SIZE
                  raise ProtocolError.new("Invalid peer SETTINGS_MAX_FRAME_SIZE: #{val}")
                end
                @peer_max_frame_size = val.to_i32
              when SETTINGS_MAX_CONCURRENT_STREAMS
                @peer_max_concurrent_streams = val
              end
            end
            wake_waiters_locked
          end
        end

        def write_raw_preface_and_settings(
          initial_window : UInt32 = DEFAULT_LOCAL_WINDOW,
          max_concurrent_streams : UInt32? = DEFAULT_MAX_CONCURRENT_STREAMS,
          max_frame_size : UInt32? = nil,
        ) : Nil
          @write_mutex.synchronize do
            @io.write(PREFACE)
            H2Grpc.write_settings(
              @io,
              initial_window: initial_window,
              max_concurrent_streams: max_concurrent_streams,
              max_frame_size: max_frame_size
            )
            H2Grpc.write_initial_conn_window_update(@io, initial_window)
          end
        end

        def write_server_preface(
          initial_window : UInt32 = DEFAULT_LOCAL_WINDOW,
          max_concurrent_streams : UInt32? = DEFAULT_MAX_CONCURRENT_STREAMS,
          max_frame_size : UInt32? = nil,
        ) : Nil
          @write_mutex.synchronize do
            H2Grpc.write_settings(
              @io,
              initial_window: initial_window,
              max_concurrent_streams: max_concurrent_streams,
              max_frame_size: max_frame_size
            )
            H2Grpc.write_initial_conn_window_update(@io, initial_window)
          end
        end

        def write_settings_ack : Nil
          @write_mutex.synchronize { H2Grpc.write_settings_ack(@io) }
        end

        def write_ping_ack(payload : Bytes) : Nil
          @write_mutex.synchronize { H2Grpc.write_frame(@io, FRAME_PING, FLAG_ACK, 0_u32, payload) }
        end

        def write_window_update(stream_id : UInt32, increment : UInt32) : Nil
          return if increment == 0_u32
          @write_mutex.synchronize { H2Grpc.write_window_update(@io, stream_id, increment) }
        end

        def write_rst_stream(stream_id : UInt32, error_code : UInt32 = ERR_CANCEL) : Nil
          @write_mutex.synchronize { H2Grpc.write_rst_stream(@io, stream_id, error_code) }
        end

        def write_goaway(
          last_stream_id : UInt32 = 0_u32,
          error_code : UInt32 = ERR_NO_ERROR,
          debug : Bytes = Bytes.empty,
        ) : Nil
          @write_mutex.synchronize { H2Grpc.write_goaway(@io, last_stream_id, error_code, debug) }
        end

        # Writes HEADERS (splitting into CONTINUATION frames if exceeding peer max_frame_size).
        def write_headers(stream_id : UInt32, header_block : Bytes, end_stream : Bool = false) : Nil
          max_sz = peer_max_frame_size
          @write_mutex.synchronize do
            write_headers_locked(stream_id, header_block, end_stream, max_sz)
            @io.flush
          end
        end

        # Writes HEADERS + a single gRPC message atomically in one flushed TCP write
        # (fast path for unary/DoGet requests and response headers + schema).
        def write_headers_and_grpc_message(
          stream_id : UInt32,
          header_block : Bytes,
          proto_bytes : Bytes,
          end_stream : Bool = false,
          compression : String? = nil,
        ) : Nil
          compressed_flag, body = prepare_grpc_body(proto_bytes, compression)
          total_len = 5 + body.size
          max_sz = peer_max_frame_size

          if total_len <= max_sz && try_reserve_send_window_exact(stream_id, total_len)
            grpc_hdr = uninitialized UInt8[5]
            grpc_hdr[0] = compressed_flag
            IO::ByteFormat::BigEndian.encode(body.size.to_u32, grpc_hdr.to_slice[1, 4])
            data_flags = end_stream ? FLAG_END_STREAM : 0_u8
            @write_mutex.synchronize do
              write_headers_locked(stream_id, header_block, false, max_sz)
              H2Grpc.write_frame_two_parts_unflushed(@io, FRAME_DATA, data_flags, stream_id, grpc_hdr.to_slice, body)
              @io.flush
            end
            return
          end

          # Fallback when payload exceeds peer_max_frame_size or available flow-control window
          @write_mutex.synchronize do
            write_headers_locked(stream_id, header_block, false, max_sz)
            @io.flush
          end
          write_grpc_body(stream_id, compressed_flag, body, end_stream: end_stream)
        end

        # Writes response HEADERS + single gRPC message + trailer HEADERS(END_STREAM)
        # in one single flushed TCP write when the message fits in the send window.
        def write_unary_grpc_response(
          stream_id : UInt32,
          resp_headers : Bytes,
          proto_bytes : Bytes,
          trailers : Bytes,
          compression : String? = nil,
        ) : Nil
          compressed_flag, body = prepare_grpc_body(proto_bytes, compression)
          total_len = 5 + body.size
          max_sz = peer_max_frame_size

          if total_len <= max_sz && try_reserve_send_window_exact(stream_id, total_len)
            grpc_hdr = uninitialized UInt8[5]
            grpc_hdr[0] = compressed_flag
            IO::ByteFormat::BigEndian.encode(body.size.to_u32, grpc_hdr.to_slice[1, 4])
            @write_mutex.synchronize do
              write_headers_locked(stream_id, resp_headers, false, max_sz)
              H2Grpc.write_frame_two_parts_unflushed(@io, FRAME_DATA, 0_u8, stream_id, grpc_hdr.to_slice, body)
              write_headers_locked(stream_id, trailers, true, max_sz)
              @io.flush
            end
            return
          end

          @write_mutex.synchronize do
            write_headers_locked(stream_id, resp_headers, false, max_sz)
            @io.flush
          end
          write_grpc_body(stream_id, compressed_flag, body, end_stream: false)
          write_headers(stream_id, trailers, end_stream: true)
        end

        # Writes response HEADERS + multiple gRPC messages + trailer HEADERS(END_STREAM)
        # atomically in ONE single flushed TCP write when all messages fit in the send window.
        def write_multi_grpc_response(
          stream_id : UInt32,
          resp_headers : Bytes,
          proto_messages : Array(Bytes),
          trailers : Bytes,
          compression : String? = nil,
        ) : Nil
          max_sz = peer_max_frame_size
          prepared = Array({UInt8, Bytes}).new(proto_messages.size) do |i|
            prepare_grpc_body(proto_messages[i], compression)
          end
          total_data = 0
          all_fit_frame = true
          prepared.each do |_, body|
            fl = 5 + body.size
            all_fit_frame = false if fl > max_sz
            total_data += fl
          end

          if all_fit_frame && (total_data == 0 || try_reserve_send_window_exact(stream_id, total_data))
            grpc_hdr = uninitialized UInt8[5]
            @write_mutex.synchronize do
              write_headers_locked(stream_id, resp_headers, false, max_sz)
              prepared.each do |cflag, body|
                grpc_hdr[0] = cflag
                IO::ByteFormat::BigEndian.encode(body.size.to_u32, grpc_hdr.to_slice[1, 4])
                H2Grpc.write_frame_two_parts_unflushed(@io, FRAME_DATA, 0_u8, stream_id, grpc_hdr.to_slice, body)
              end
              write_headers_locked(stream_id, trailers, true, max_sz)
              @io.flush
            end
            return
          end

          # Fallback: stream individually with full flow control
          @write_mutex.synchronize do
            write_headers_locked(stream_id, resp_headers, false, max_sz)
            @io.flush
          end
          prepared.each do |cflag, body|
            write_grpc_body(stream_id, cflag, body, end_stream: false)
          end
          write_headers(stream_id, trailers, end_stream: true)
        end

        # Writes a gRPC length-prefixed message over flow-controlled DATA frames
        # without copying `proto_bytes` when uncompressed.
        def write_grpc_message(
          stream_id : UInt32,
          proto_bytes : Bytes,
          end_stream : Bool = false,
          compression : String? = nil,
        ) : Nil
          compressed_flag, body = prepare_grpc_body(proto_bytes, compression)
          write_grpc_body(stream_id, compressed_flag, body, end_stream: end_stream)
        end

        private def prepare_grpc_body(proto_bytes : Bytes, compression : String?) : {UInt8, Bytes}
          case compression
          when "gzip"
            {1_u8, Gzip.compress(proto_bytes)}
          when "zstd"
            {1_u8, Zstd.compress(proto_bytes)}
          when nil, "", "identity"
            {0_u8, proto_bytes}
          else
            raise UnsupportedError.new("Unsupported gRPC compression encoding: #{compression.inspect}")
          end
        end

        private def write_grpc_body(
          stream_id : UInt32,
          compressed_flag : UInt8,
          body : Bytes,
          end_stream : Bool,
        ) : Nil
          grpc_hdr = uninitialized UInt8[5]
          grpc_hdr[0] = compressed_flag
          IO::ByteFormat::BigEndian.encode(body.size.to_u32, grpc_hdr.to_slice[1, 4])
          total = 5 + body.size

          # Fast path: reserve chunks and coalesce flush at the end of the message
          first_chunk = reserve_send_window(stream_id, total)
          if first_chunk >= 5
            body_in_first = first_chunk - 5
            is_last = (body_in_first == body.size)
            flags = (end_stream && is_last) ? FLAG_END_STREAM : 0_u8
            @write_mutex.synchronize do
              H2Grpc.write_frame_two_parts_unflushed(
                @io, FRAME_DATA, flags, stream_id, grpc_hdr.to_slice, body[0, body_in_first]
              )
              @io.flush if is_last
            end
            return if is_last

            offset = body_in_first
            while offset < body.size
              # Try non-blocking reserve first; flush before blocking if window is exhausted
              chunk_len = try_reserve_send_window(stream_id, body.size - offset)
              if chunk_len == 0
                @write_mutex.synchronize { @io.flush }
                chunk_len = reserve_send_window(stream_id, body.size - offset)
              end
              is_last = (offset + chunk_len) == body.size
              flags = (end_stream && is_last) ? FLAG_END_STREAM : 0_u8
              @write_mutex.synchronize do
                H2Grpc.write_frame_unflushed(@io, FRAME_DATA, flags, stream_id, body[offset, chunk_len])
                @io.flush if is_last
              end
              offset += chunk_len
            end
          else
            # Tiny flow-control window (< 5 bytes): fall back to contiguous framed buffer
            framed = Bytes.new(total)
            grpc_hdr.to_slice.copy_to(framed)
            body.copy_to(framed + 5) if body.size > 0
            # First chunk already reserved above
            is_last = first_chunk == total
            flags = (end_stream && is_last) ? FLAG_END_STREAM : 0_u8
            @write_mutex.synchronize do
              H2Grpc.write_frame(@io, FRAME_DATA, flags, stream_id, framed[0, first_chunk])
            end
            write_data(stream_id, framed[first_chunk..], end_stream: end_stream) unless is_last
          end
        end

        private def write_headers_locked(stream_id : UInt32, header_block : Bytes, end_stream : Bool, max_sz : Int32) : Nil
          if header_block.size <= max_sz
            flags = FLAG_END_HEADERS | (end_stream ? FLAG_END_STREAM : 0_u8)
            H2Grpc.write_frame_unflushed(@io, FRAME_HEADERS, flags, stream_id, header_block)
          else
            offset = 0
            first = true
            while offset < header_block.size
              chunk_len = Math.min(max_sz, header_block.size - offset)
              is_last = (offset + chunk_len) == header_block.size
              if first
                flags = (end_stream ? FLAG_END_STREAM : 0_u8) | (is_last ? FLAG_END_HEADERS : 0_u8)
                H2Grpc.write_frame_unflushed(@io, FRAME_HEADERS, flags, stream_id, header_block[offset, chunk_len])
                first = false
              else
                flags = is_last ? FLAG_END_HEADERS : 0_u8
                H2Grpc.write_frame_unflushed(@io, FRAME_CONTINUATION, flags, stream_id, header_block[offset, chunk_len])
              end
              offset += chunk_len
            end
          end
        end

        # Writes `data` as one or more HTTP/2 DATA frames respecting both
        # connection-level and per-stream flow-control windows and peer max_frame_size.
        def write_data(stream_id : UInt32, data : Bytes, end_stream : Bool = false) : Nil
          if data.empty?
            flags = end_stream ? FLAG_END_STREAM : 0_u8
            @write_mutex.synchronize do
              H2Grpc.write_frame(@io, FRAME_DATA, flags, stream_id, Bytes.empty)
            end
            return
          end

          offset = 0
          while offset < data.size
            chunk_len = try_reserve_send_window(stream_id, data.size - offset)
            if chunk_len == 0
              @write_mutex.synchronize { @io.flush } if offset > 0
              chunk_len = reserve_send_window(stream_id, data.size - offset)
            end
            is_last = (offset + chunk_len) == data.size
            flags = (end_stream && is_last) ? FLAG_END_STREAM : 0_u8
            @write_mutex.synchronize do
              H2Grpc.write_frame_unflushed(@io, FRAME_DATA, flags, stream_id, data[offset, chunk_len])
              @io.flush if is_last
            end
            offset += chunk_len
          end
        end

        private def try_reserve_send_window_exact(stream_id : UInt32, wanted : Int32) : Bool
          @fc_mutex.synchronize do
            return false if @closed.get || @reset_streams.includes?(stream_id)
            sw = @stream_windows[stream_id]?
            if sw.nil?
              sw = @peer_initial_window
              @stream_windows[stream_id] = sw
            end
            avail = Math.min(@conn_send_window, sw)
            if avail >= wanted.to_i64
              @conn_send_window -= wanted
              @stream_windows[stream_id] = sw - wanted
              true
            else
              false
            end
          end
        end

        private def try_reserve_send_window(stream_id : UInt32, wanted : Int32) : Int32
          @fc_mutex.synchronize do
            raise IO::Error.new("HTTP/2 connection closed") if @closed.get
            if @reset_streams.includes?(stream_id)
              raise Error.new("HTTP/2 stream #{stream_id} was reset by peer")
            end
            sw = @stream_windows[stream_id]?
            if sw.nil?
              sw = @peer_initial_window
              @stream_windows[stream_id] = sw
            end
            avail = Math.min(@conn_send_window, sw)
            if avail > 0
              take = Math.min(Math.min(avail, @peer_max_frame_size.to_i64), wanted.to_i64).to_i32
              @conn_send_window -= take
              @stream_windows[stream_id] = sw - take
              take
            else
              0
            end
          end
        end

        private def reserve_send_window(stream_id : UInt32, wanted : Int32) : Int32
          deadline = @write_timeout.try { |t| Time.instant + t }

          loop do
            wait_ch : Channel(Nil)? = nil

            allocated = @fc_mutex.synchronize do
              raise IO::Error.new("HTTP/2 connection closed") if @closed.get
              if @reset_streams.includes?(stream_id)
                raise Error.new("HTTP/2 stream #{stream_id} was reset by peer")
              end

              sw = @stream_windows[stream_id]?
              if sw.nil?
                sw = @peer_initial_window
                @stream_windows[stream_id] = sw
              end

              avail = Math.min(@conn_send_window, sw)
              if avail > 0
                take = Math.min(Math.min(avail, @peer_max_frame_size.to_i64), wanted.to_i64).to_i32
                @conn_send_window -= take
                @stream_windows[stream_id] = sw - take
                take
              else
                ch = Channel(Nil).new(1)
                @waiters << ch
                wait_ch = ch
                0
              end
            end

            return allocated if allocated > 0

            ch = wait_ch.not_nil!
            if dl = deadline
              rem = dl - Time.instant
              if rem <= Time::Span.zero
                remove_waiter(ch)
                raise IO::TimeoutError.new("Timed out waiting for HTTP/2 flow-control WINDOW_UPDATE")
              end
              select
              when ch.receive?
              when timeout(rem)
                remove_waiter(ch)
                raise IO::TimeoutError.new("Timed out waiting for HTTP/2 flow-control WINDOW_UPDATE")
              end
            else
              ch.receive?
            end
          end
        end

        private def remove_waiter(ch : Channel(Nil)) : Nil
          @fc_mutex.synchronize { @waiters.delete(ch) }
        end

        private def wake_waiters_locked : Nil
          return if @waiters.empty?
          @waiters.each do |ch|
            ch.close unless ch.closed?
          end
          @waiters.clear
        end
      end

      # Extracts complete 5-byte length-prefixed gRPC messages from an accumulating buffer,
      # enforcing `max_message_bytes` (preventing UInt32 -> Int32 negative-length overflow)
      # and bounded `gzip` / `zstd` decompression (`max_decompressed_bytes`).
      class GrpcMessageDecoder
        property? gzip : Bool
        property encoding : String?
        getter max_message_bytes : Int32
        getter max_decompressed_bytes : Int32

        @buf = IO::Memory.new
        @read_pos = 0
        # Direct exact-sized assembly buffer for multi-frame uncompressed messages
        # (eliminates repeated IO::Memory doubling/memcpy on 16 KiB frame boundaries).
        @asm_buf : Bytes? = nil
        @asm_filled : Int32 = 0
        @asm_compressed : UInt8 = 0_u8

        def initialize(
          @gzip : Bool = false,
          @encoding : String? = nil,
          @max_message_bytes : Int32 = DEFAULT_MAX_MESSAGE_BYTES,
          @max_decompressed_bytes : Int32 = DEFAULT_MAX_DECOMPRESSED_BYTES,
        )
        end

        def push(chunk : Bytes) : Nil
          return if chunk.empty?
          @buf.seek(0, IO::Seek::End)
          @buf.write(chunk)
        end

        # Zero-copy fast path when a complete uncompressed message arrives in a single
        # DATA frame, plus exact-sized direct assembly for multi-frame messages.
        def push_and_each_message(chunk : Bytes, &) : Nil
          cur = chunk
          while !cur.empty?
            # Fast continuation of an in-flight multi-frame message assembly
            if abuf = @asm_buf
              rem = abuf.size - @asm_filled
              if cur.size <= rem
                cur.copy_to(abuf + @asm_filled)
                @asm_filled += cur.size
                if @asm_filled == abuf.size
                  cflag = @asm_compressed
                  @asm_buf = nil
                  @asm_filled = 0
                  yield decode_assembled_payload(abuf, cflag)
                end
                return
              else
                # Chunk finishes current message AND starts next message
                cur[0, rem].copy_to(abuf + @asm_filled)
                cflag = @asm_compressed
                @asm_buf = nil
                @asm_filled = 0
                yield decode_assembled_payload(abuf, cflag)
                cur = cur[rem..]
                next
              end
            end

            if @buf.size == 0 && @read_pos == 0 && cur.size >= 5
              compressed = cur[0]
              raw_len = IO::ByteFormat::BigEndian.decode(UInt32, cur[1, 4])
              if raw_len > @max_message_bytes.to_u32
                raise Error.new(
                  "gRPC message length #{raw_len} exceeds max_message_bytes (#{@max_message_bytes})"
                )
              end
              msg_len = raw_len.to_i32
              if 5 + msg_len == cur.size
                if compressed == 0_u8
                  yield cur[5, msg_len]
                  return
                elsif compressed == 1_u8
                  yield decode_assembled_payload(cur[5, msg_len], compressed)
                  return
                end
              elsif 5 + msg_len > cur.size && (compressed == 0_u8 || compressed == 1_u8)
                # Allocate exact final payload size ONCE and fill directly across subsequent frames
                target = Bytes.new(msg_len)
                avail_body = cur.size - 5
                cur[5, avail_body].copy_to(target) if avail_body > 0
                @asm_buf = target
                @asm_filled = avail_body
                @asm_compressed = compressed
                return
              end
            end
            push(cur)
            each_message { |m| yield m }
            return
          end
        end

        private def decode_assembled_payload(payload : Bytes, compressed : UInt8) : Bytes
          if compressed == 0_u8
            payload
          elsif compressed == 1_u8
            enc = @encoding || (@gzip ? "gzip" : nil)
            case enc
            when "gzip"
              Gzip.decompress(payload, @max_decompressed_bytes)
            when "zstd"
              Zstd.decompress(payload, @max_decompressed_bytes)
            else
              raise UnsupportedError.new("Compressed gRPC message received without gzip or zstd encoding enabled")
            end
          else
            raise Error.new("Invalid gRPC compression flag: #{compressed}")
          end
        end

        def each_message(&) : Nil
          loop do
            available = @buf.size - @read_pos
            break if available < 5

            raw = @buf.to_slice
            compressed = raw[@read_pos]
            raw_len = IO::ByteFormat::BigEndian.decode(UInt32, raw[@read_pos + 1, 4])
            if raw_len > @max_message_bytes.to_u32
              raise Error.new(
                "gRPC message length #{raw_len} exceeds max_message_bytes (#{@max_message_bytes})"
              )
            end
            msg_len = raw_len.to_i32
            break if available < 5 + msg_len

            if compressed == 0_u8 && @read_pos == 0 && 5 + msg_len == @buf.size
              # Transfer ownership of the exact-sized accumulated buffer with zero copy!
              payload = raw[5, msg_len]
              @buf = IO::Memory.new
              @read_pos = 0
              yield payload
              return
            end

            payload = Bytes.new(msg_len)
            raw[@read_pos + 5, msg_len].copy_to(payload) if msg_len > 0
            @read_pos += 5 + msg_len

            if compressed == 1_u8
              enc = @encoding || (@gzip ? "gzip" : nil)
              case enc
              when "gzip"
                payload = Gzip.decompress(payload, @max_decompressed_bytes)
              when "zstd"
                payload = Zstd.decompress(payload, @max_decompressed_bytes)
              else
                raise UnsupportedError.new("Compressed gRPC message received without gzip or zstd encoding enabled")
              end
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
