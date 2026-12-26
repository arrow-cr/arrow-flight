require "compress/gzip"
require "zstd"
require "socket"
require "sync"
require "arrow-buffer"
require "arrow-ipc"

module Arrow
  module Flight
    # Pure-Crystal RFC 7540 HTTP/2 (h2c & h2 over TLS) + RFC 7541 HPACK + gRPC
    # length-prefixed wire framing used by `FlightServer` and `FlightClient`.
    module H2Grpc
      # :nodoc:
      PREFACE = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_slice

      # :nodoc:
      FRAME_DATA = 0x0_u8
      # :nodoc:
      FRAME_HEADERS = 0x1_u8
      # :nodoc:
      FRAME_PRIORITY = 0x2_u8
      # :nodoc:
      FRAME_RST_STREAM = 0x3_u8
      # :nodoc:
      FRAME_SETTINGS = 0x4_u8
      # :nodoc:
      FRAME_PING = 0x6_u8
      # :nodoc:
      FRAME_GOAWAY = 0x7_u8
      # :nodoc:
      FRAME_WINDOW_UPDATE = 0x8_u8
      # :nodoc:
      FRAME_CONTINUATION = 0x9_u8

      # :nodoc:
      FLAG_END_STREAM = 0x1_u8
      # :nodoc:
      FLAG_ACK = 0x1_u8
      # :nodoc:
      FLAG_END_HEADERS = 0x4_u8
      # :nodoc:
      FLAG_PADDED = 0x8_u8
      # :nodoc:
      FLAG_PRIORITY = 0x20_u8

      # :nodoc:
      SETTINGS_HEADER_TABLE_SIZE = 0x1_u16
      # :nodoc:
      SETTINGS_ENABLE_PUSH = 0x2_u16
      # :nodoc:
      SETTINGS_MAX_CONCURRENT_STREAMS = 0x3_u16
      # :nodoc:
      SETTINGS_INITIAL_WINDOW = 0x4_u16
      # :nodoc:
      SETTINGS_MAX_FRAME_SIZE = 0x5_u16
      # :nodoc:
      SETTINGS_MAX_HEADER_LIST_SIZE = 0x6_u16

      # :nodoc:
      ERR_NO_ERROR = 0x0_u32
      # :nodoc:
      ERR_PROTOCOL_ERROR = 0x1_u32
      # :nodoc:
      ERR_INTERNAL_ERROR = 0x2_u32
      # :nodoc:
      ERR_FLOW_CONTROL_ERROR = 0x3_u32
      # :nodoc:
      ERR_SETTINGS_TIMEOUT = 0x4_u32
      # :nodoc:
      ERR_STREAM_CLOSED = 0x5_u32
      # :nodoc:
      ERR_FRAME_SIZE_ERROR = 0x6_u32
      # :nodoc:
      ERR_REFUSED_STREAM = 0x7_u32
      # :nodoc:
      ERR_CANCEL = 0x8_u32
      # :nodoc:
      ERR_COMPRESSION_ERROR = 0x9_u32
      # :nodoc:
      ERR_ENHANCE_YOUR_CALM = 0xb_u32

      # :nodoc:
      MAX_DATA_CHUNK = 16_384
      # Minimum RFC 7540 `SETTINGS_MAX_FRAME_SIZE` (16 KiB).
      MIN_MAX_FRAME_SIZE = 16_384_u32
      # Maximum RFC 7540 `SETTINGS_MAX_FRAME_SIZE` (16 MiB - 1).
      MAX_MAX_FRAME_SIZE = 16_777_215_u32
      # Default advertised HTTP/2 maximum frame size (1 MiB).
      DEFAULT_MAX_FRAME_SIZE = 1_048_576_u32
      # Default advertised maximum concurrent HTTP/2 streams per connection (`128`).
      DEFAULT_MAX_CONCURRENT_STREAMS = 128_u32
      # RFC 7540 initial flow-control window size (`65_535` bytes).
      RFC_INITIAL_WINDOW_SIZE = 65_535_i64
      # Maximum RFC 7540 flow-control window size (`2^31 - 1` bytes).
      MAX_WINDOW_SIZE = 0x7FFF_FFFF_i64
      # Default local HTTP/2 connection and stream flow-control window (16 MiB).
      DEFAULT_LOCAL_WINDOW = 16_777_216_u32
      # Default maximum compressed gRPC message size (512 MiB). Other implementations send a
      # whole record batch as one message whatever its size.
      DEFAULT_MAX_MESSAGE_BYTES = 512 * 1024 * 1024
      # Default maximum decompressed gRPC message size (512 MiB).
      DEFAULT_MAX_DECOMPRESSED_BYTES = 512 * 1024 * 1024
      # Default bound on the received message bytes a server keeps in memory per connection (1 GiB).
      DEFAULT_MAX_CONNECTION_BYTES = 1024_i64 * 1024 * 1024
      # Default size (256 MiB) above which outgoing record batches are split into several messages.
      DEFAULT_MAX_BATCH_BYTES = 256 * 1024 * 1024

      # Maximum decoded (and accumulated HEADERS + CONTINUATION) header list size (256 KiB).
      MAX_HEADER_LIST_BYTES = 256 * 1024
      # :nodoc:
      # Header table size advertised in our SETTINGS, hence the upper bound for any
      # dynamic table size update sent by the peer's HPACK encoder.
      HPACK_TABLE_SIZE = 4096
      # :nodoc:
      # Bound on queued SETTINGS/PING ACK, WINDOW_UPDATE and RST_STREAM bytes for a
      # peer that keeps soliciting replies without reading them.
      MAX_PENDING_CONTROL_BYTES = 1024 * 1024
      # :nodoc:
      # Only six settings exist; more entries than this are an attempt to waste our time.
      MAX_SETTINGS_ENTRIES = 128
      # :nodoc:
      # gRPC peers reject trailers above ~8 KiB, which would hide the status itself.
      MAX_GRPC_MESSAGE_BYTES = 6 * 1024

      # Raised when an inbound HTTP/2 frame exceeds `max_frame_size`.
      class FrameSizeError < Error
      end

      # Raised when HTTP/2 connection or stream flow-control windows are violated or exhausted.
      class FlowControlError < Error
      end

      # Raised on malformed HTTP/2, HPACK, or gRPC wire frames.
      class ProtocolError < Error
      end

      # Raised when an HPACK header block cannot be decoded (RFC 7541 decoding error).
      class CompressionError < ProtocolError
      end

      # Raised when a peer exceeds local resource limits (header floods, control-frame floods).
      class ResourceLimitError < ProtocolError
      end

      # Raised when a gRPC message exceeds `max_message_bytes` or `max_decompressed_bytes`, or a
      # connection exceeds its receive memory limit. Reported to peers as `RESOURCE_EXHAUSTED`.
      class MessageTooLargeError < Error
      end

      # :nodoc:
      # Maps a connection-fatal exception to its RFC 7540 Section 7 `GOAWAY` error code.
      def self.goaway_code(ex : Exception) : UInt32
        case ex
        when FrameSizeError     then ERR_FRAME_SIZE_ERROR
        when FlowControlError   then ERR_FLOW_CONTROL_ERROR
        when CompressionError   then ERR_COMPRESSION_ERROR
        when ResourceLimitError then ERR_ENHANCE_YOUR_CALM
        when Error              then ERR_PROTOCOL_ERROR
        else                         ERR_INTERNAL_ERROR
        end
      end

      # :nodoc:
      # Percent-encodes a `grpc-message` trailer value: bytes outside printable ASCII
      # (and `%`) are not valid HTTP/2 header content. Overlong messages are truncated.
      def self.encode_grpc_message_text(message : String) : String
        bytes = message.to_slice
        return message if bytes.size <= MAX_GRPC_MESSAGE_BYTES && bytes.all? { |b| b >= 0x20_u8 && b <= 0x7E_u8 && b != 0x25_u8 }
        String.build do |io|
          written = 0
          message.each_char do |ch|
            plain = ch.ascii? && ch.ord >= 0x20 && ch.ord <= 0x7E && ch != '%'
            written += plain ? 1 : ch.bytesize * 3
            if written > MAX_GRPC_MESSAGE_BYTES
              io << "..."
              break
            end
            if plain
              io << ch
            else
              ch.each_byte do |b|
                io << '%'
                io << '0' if b < 0x10_u8
                b.to_s(io, 16, upcase: true)
              end
            end
          end
        end
      end

      # :nodoc:
      # Decodes a percent-encoded `grpc-message`, passing malformed escapes through verbatim.
      def self.decode_grpc_message_text(value : String) : String
        return value unless value.includes?('%')
        bytes = value.to_slice
        text = String.build(bytes.size) do |io|
          i = 0
          while i < bytes.size
            if bytes[i] == 0x25_u8 && i + 2 < bytes.size &&
               (hi = bytes[i + 1].unsafe_chr.to_i?(16)) && (lo = bytes[i + 2].unsafe_chr.to_i?(16))
              io.write_byte((hi * 16 + lo).to_u8)
              i += 3
            else
              io.write_byte(bytes[i])
              i += 1
            end
          end
        end
        text.scrub
      end

      # :nodoc:
      # Raises unless `name` and `value` can be sent as a header field: line breaks and other
      # control characters would become header fields of their own once a proxy translates the
      # request to HTTP/1.1. The message does not contain the value, which may be a credential.
      def self.check_header(name : String, value : String) : Nil
        raise ArgumentError.new("Invalid header name #{name.inspect}") unless valid_header_name?(name)
        raise ArgumentError.new("The value of header #{name.inspect} contains control characters") unless valid_header_value?(value)
      end

      # :nodoc:
      # Whether `name` is a lowercase RFC 9110 token.
      def self.valid_header_name?(name : String) : Bool
        !name.empty? && name.to_slice.all? do |byte|
          case byte.unsafe_chr
          when 'a'..'z', '0'..'9', '-', '_', '.', '!', '#', '$', '%', '&', '\'', '*', '+', '^', '`', '|', '~' then true
          else                                                                                                     false
          end
        end
      end

      # :nodoc:
      def self.valid_header_value?(value : String) : Bool
        value.to_slice.all? { |byte| byte >= 0x20_u8 && byte != 0x7F_u8 || byte == 0x09_u8 }
      end

      # :nodoc:
      # Size of a gRPC message with its 5-byte prefix.
      def self.framed_size(message_size : Int) : Int32
        if message_size.to_i64 > Int32::MAX - 5
          raise MessageTooLargeError.new("gRPC message of #{message_size} bytes exceeds the 2 GiB limit")
        end
        message_size.to_i32 + 5
      end

      # :nodoc:
      @[Link("z")]
      lib LibZReset
        fun inflate_reset = inflateReset(stream : LibZ::ZStream*) : LibZ::Error
      end

      # Off-GC `LibC.malloc`-backed growable byte buffer (`IO`) for zero-GC-churn
      # HTTP/2 framing, Arrow IPC serialization, and gRPC compression/decompression.
      #
      # Memory is invisible to Boehm GC (no mark-phase scanning, no heap pressure).
      # Callers MUST NOT retain slices from `#to_slice` after returning the buffer
      # to `BufferPool` or calling `#free`.

      # :nodoc:
      class NativeByteBuffer < IO
        include Arrow::IPC::DirectWritableBuffer

        DEFAULT_INITIAL_CAPACITY = 16_384

        @ptr : Pointer(UInt8)
        @cap : Int32
        @len : Int32
        @freed : Bool = false

        getter size : Int32
        getter capacity : Int32
        # `true` while owned by `BufferPool` (guarded by the pool mutex).
        property? pooled : Bool = false

        def initialize(initial_capacity : Int32 = DEFAULT_INITIAL_CAPACITY)
          cap = Math.max(initial_capacity, 64)
          raw = LibC.malloc(LibC::SizeT.new(cap))
          raise Error.new("Failed to allocate #{cap}-byte native Flight buffer") if raw.null?
          @ptr = raw.as(Pointer(UInt8))
          @cap = cap
          @len = 0
          @size = 0
          @capacity = cap
        end

        def finalize
          free
        end

        def free : Nil
          return if @freed
          @freed = true
          unless @ptr.null?
            LibC.free(@ptr.as(Void*))
            @ptr = Pointer(UInt8).null
          end
          @cap = 0
          @len = 0
          @size = 0
          @capacity = 0
        end

        @[AlwaysInline]
        def empty? : Bool
          @len == 0
        end

        @[AlwaysInline]
        def clear : Nil
          @len = 0
          @size = 0
        end

        @[AlwaysInline]
        def to_slice : Bytes
          @len == 0 ? Bytes.empty : Bytes.new(@ptr, @len)
        end

        def to_gc_bytes : Bytes
          return Bytes.empty if @len == 0
          result = Bytes.new(@len)
          Intrinsics.memcpy(result.to_unsafe.as(Void*), @ptr.as(Void*), @len.to_u64, false)
          result
        ensure
          Arrow.keep_alive(self)
        end

        def ensure_capacity(needed : Int32) : Nil
          return if needed <= @cap
          raise MessageTooLargeError.new("Message exceeds the 2 GiB buffer limit") if needed < 0
          new_cap = @cap.to_i64
          new_cap = 64_i64 if new_cap < 64_i64
          while new_cap < needed.to_i64
            new_cap <<= 1
          end
          new_cap = needed.to_i64 if new_cap > Int32::MAX.to_i64
          raw = LibC.realloc(@ptr.as(Void*), LibC::SizeT.new(new_cap))
          raise Error.new("Failed to grow native Flight buffer to #{new_cap} bytes") if raw.null?
          @ptr = raw.as(Pointer(UInt8))
          @cap = new_cap.to_i32
          @capacity = @cap
        end

        @[AlwaysInline]
        def writable_slice(min_bytes : Int32) : Bytes
          needed = @len.to_i64 + min_bytes.to_i64
          raise MessageTooLargeError.new("Message exceeds the 2 GiB buffer limit") if needed > Int32::MAX.to_i64
          ensure_capacity(needed.to_i32)
          Bytes.new(@ptr + @len, @cap - @len)
        end

        @[AlwaysInline]
        def advance(n : Int32) : Nil
          @len += n
          @size = @len
        end

        def write(slice : Bytes) : Nil
          n = slice.size
          return if n == 0
          needed = @len.to_i64 + n.to_i64
          raise MessageTooLargeError.new("Message exceeds the 2 GiB buffer limit") if needed > Int32::MAX.to_i64
          ensure_capacity(needed.to_i32)
          Intrinsics.memcpy((@ptr + @len).as(Void*), slice.to_unsafe.as(Void*), n.to_u64, false)
          @len += n
          @size = @len
        end

        @[AlwaysInline]
        def write_byte(byte : UInt8) : Nil
          ensure_capacity(@len + 1) if @len >= @cap
          @ptr[@len] = byte
          @len += 1
          @size = @len
        end

        @[AlwaysInline]
        def pos : Int64
          @len.to_i64
        end

        def read(slice : Bytes) : Int32
          0
        end
      end

      # Thread-safe and fiber-safe pool of off-GC `NativeByteBuffer` instances.

      # :nodoc:
      module BufferPool
        extend self

        MAX_POOLED         = 16
        MAX_RETAINED_BYTES = 4 * 1024 * 1024 # 4 MiB
        INITIAL_CAPACITY   = 16_384

        @@mutex = Sync::Mutex.new
        @@pool = Array(NativeByteBuffer).new(MAX_POOLED)

        def checkout(min_capacity : Int32 = INITIAL_CAPACITY) : NativeByteBuffer
          # Avoid popping and growing a warm pooled buffer for one-off oversized requests
          if min_capacity > MAX_RETAINED_BYTES
            return NativeByteBuffer.new(min_capacity)
          end
          buf = @@mutex.synchronize do
            popped = @@pool.pop?
            popped.pooled = false if popped
            popped
          end
          if buf
            buf.clear
            buf.ensure_capacity(min_capacity) if min_capacity > buf.capacity
            buf
          else
            NativeByteBuffer.new(Math.max(min_capacity, INITIAL_CAPACITY))
          end
        end

        def checkin(buf : NativeByteBuffer) : Nil
          if buf.capacity > MAX_RETAINED_BYTES
            buf.free
            return
          end
          discard = false
          @@mutex.synchronize do
            # Never hand the same buffer to two owners if it is returned twice.
            return if buf.pooled?
            buf.clear
            if @@pool.size < MAX_POOLED
              buf.pooled = true
              @@pool << buf
            else
              discard = true
            end
          end
          buf.free if discard
        end

        def with_buffer(min_capacity : Int32 = INITIAL_CAPACITY, & : NativeByteBuffer -> T) : T forall T
          buf = checkout(min_capacity)
          begin
            yield buf
          ensure
            checkin(buf)
          end
        end

        def pooled_count : Int32
          @@mutex.synchronize { @@pool.size }
        end

        def clear : Nil
          drained = @@mutex.synchronize do
            @@pool.each(&.pooled = false)
            list = @@pool.dup
            @@pool.clear
            list
          end
          drained.each(&.free)
        end
      end

      # Exclusively owned message payload backed by a checked-out `NativeByteBuffer`.
      # Safe to transfer across fibers/threads through channels/queues; call `#release`
      # once processing completes to return the underlying buffer to `BufferPool`.

      # :nodoc:
      class PooledMessage
        # Messages up to this size are kept on the GC heap: a native buffer has at least 16 KiB, so
        # that queued small messages would occupy many times what was received.
        MAX_SMALL_BYTES = 4096
        # What a queued message occupies besides its contents.
        private OVERHEAD = 64

        @buf : NativeByteBuffer?
        @offset : Int32
        @len : Int32
        @small : Bytes = Bytes.empty
        # How the contents are compressed, if they still are.
        getter encoding : String?

        def self.empty : PooledMessage
          new(nil, 0, 0)
        end

        # Copies `contents`.
        def self.copy(contents : Bytes, encoding : String? = nil) : PooledMessage
          return new(contents.dup, encoding) if contents.size <= MAX_SMALL_BYTES
          buffer = BufferPool.checkout(contents.size)
          buffer.write(contents)
          new(buffer, 0, contents.size, encoding)
        end

        # Takes ownership of `buffer`.
        def self.take(buffer : NativeByteBuffer, encoding : String? = nil) : PooledMessage
          return new(buffer, 0, buffer.size, encoding) if buffer.size > MAX_SMALL_BYTES
          contents = buffer.to_gc_bytes
          BufferPool.checkin(buffer)
          new(contents, encoding)
        end

        def initialize(@buf : NativeByteBuffer?, @offset : Int32 = 0, @len : Int32 = 0, @encoding : String? = nil)
        end

        protected def initialize(@small : Bytes, @encoding : String?)
          @buf = nil
          @offset = 0
          @len = @small.size
        end

        # Memory it occupies until it is released.
        def memory_size : Int64
          (@buf.try(&.capacity) || @small.size).to_i64 + OVERHEAD
        end

        @[AlwaysInline]
        def bytes : Bytes
          if b = @buf
            @len == 0 ? Bytes.empty : b.to_slice[@offset, @len]
          else
            @small
          end
        end

        # Payload length in bytes.
        @[AlwaysInline]
        def size : Int32
          @len
        end

        def to_gc_bytes : Bytes
          s = bytes
          return Bytes.empty if s.empty?
          result = Bytes.new(s.size)
          Intrinsics.memcpy(result.to_unsafe.as(Void*), s.to_unsafe.as(Void*), s.size.to_u64, false)
          result
        ensure
          Arrow.keep_alive(self)
        end

        def release : Nil
          if b = @buf
            @buf = nil
            @offset = 0
            @len = 0
            BufferPool.checkin(b)
          else
            @small = Bytes.empty
            @len = 0
          end
        end
      end

      # Bounded Zstd compression/decompression helper delegating context pooling
      # and compression directly to `::Zstd` while strictly enforcing
      # `max_decompressed_bytes` during streaming decompression.

      # :nodoc:
      module Zstd
        extend self

        CONTENTSIZE_UNKNOWN = ::LibZstd::CONTENTSIZE_UNKNOWN
        CONTENTSIZE_ERROR   = ::LibZstd::CONTENTSIZE_ERROR

        def compress_into(src : Bytes, buf : NativeByteBuffer, level : Int32 = 3) : Nil
          bound = ::Zstd.compress_bound(src.size)
          dst = buf.writable_slice(bound)
          written = ::Zstd.with_cctx { |cctx| ::Zstd.compress_into_with_ctx(cctx, src, dst, level) }
          buf.advance(written)
        rescue ex : ::Zstd::Error
          raise Error.new(ex.message)
        end

        def with_compressed(src : Bytes, level : Int32 = 3, & : Bytes -> T) : T forall T
          bound = ::Zstd.compress_bound(src.size)
          BufferPool.with_buffer(bound) do |buf|
            compress_into(src, buf, level)
            yield buf.to_slice
          end
        end

        def compress(src : Bytes, level : Int32 = 3) : Bytes
          ::Zstd.with_cctx { |cctx| ::Zstd.compress_with_ctx(cctx, src, level) }
        rescue ex : ::Zstd::Error
          raise Error.new(ex.message)
        end

        def decompress_into(
          src : Bytes,
          buf : NativeByteBuffer,
          max_decompressed_bytes : Int32 = DEFAULT_MAX_DECOMPRESSED_BYTES,
        ) : Nil
          return if src.empty?

          # Fast-reject frames whose declared content size already exceeds limit.
          declared = ::LibZstd.get_frame_content_size(src.to_unsafe.as(Void*), LibC::SizeT.new(src.size))
          if declared == CONTENTSIZE_ERROR
            raise Error.new("Invalid zstd compressed frame header")
          elsif declared != CONTENTSIZE_UNKNOWN
            if declared > max_decompressed_bytes.to_u64
              raise MessageTooLargeError.new(
                "Decompressed zstd gRPC payload size #{declared} exceeds max_decompressed_bytes #{max_decompressed_bytes}"
              )
            end
            if declared <= 4_194_304_u64 && declared > 0_u64
              buf.ensure_capacity(buf.size + declared.to_i32)
            end
          end

          dctx = begin
            ::Zstd.acquire_dctx
          rescue ex : ::Zstd::Error
            raise Error.new(ex.message)
          end
          reusable = false
          begin
            in_buf = ::LibZstd::InBuffer.new(
              src: src.to_unsafe.as(Void*),
              size: LibC::SizeT.new(src.size),
              pos: LibC::SizeT.new(0),
            )
            total = 0_i64
            last_ret = LibC::SizeT.new(1)

            loop do
              prev_in = in_buf.pos
              out_slice = buf.writable_slice(16_384)
              chunk_cap = out_slice.size
              rem = max_decompressed_bytes.to_i64 - total + 1_i64
              chunk_cap = Math.max(1, rem.to_i32) if rem < chunk_cap.to_i64
              out_buf = ::LibZstd::OutBuffer.new(
                dst: out_slice.to_unsafe.as(Void*),
                size: LibC::SizeT.new(chunk_cap),
                pos: LibC::SizeT.new(0),
              )
              ret = ::LibZstd.decompress_stream(dctx, pointerof(out_buf), pointerof(in_buf))
              if ::LibZstd.is_error(ret) != 0_u32
                raise Error.new("Zstd decompression failed: #{String.new(::LibZstd.get_error_name(ret))}")
              end
              last_ret = ret
              produced = out_buf.pos.to_i64
              if produced > 0
                total += produced
                if total > max_decompressed_bytes.to_i64
                  raise MessageTooLargeError.new(
                    "Decompressed zstd gRPC payload exceeds max_decompressed_bytes (#{max_decompressed_bytes})"
                  )
                end
                buf.advance(produced.to_i32)
              end
              break if in_buf.pos >= in_buf.size && (ret == 0 || (produced == 0 && in_buf.pos == prev_in))
            end

            raise Error.new("Truncated zstd frame in gRPC message") if last_ret != 0
            reusable = true
          ensure
            if reusable
              ::Zstd.release_dctx(dctx)
            else
              ::LibZstd.free_dctx(dctx)
            end
          end
        end

        def with_decompressed(
          src : Bytes,
          max_decompressed_bytes : Int32 = DEFAULT_MAX_DECOMPRESSED_BYTES,
          & : Bytes -> T
        ) : T forall T
          return yield Bytes.empty if src.empty?
          BufferPool.with_buffer do |buf|
            decompress_into(src, buf, max_decompressed_bytes)
            yield buf.to_slice
          end
        end

        def decompress(src : Bytes, max_decompressed_bytes : Int32 = DEFAULT_MAX_DECOMPRESSED_BYTES) : Bytes
          return Bytes.empty if src.empty?
          BufferPool.with_buffer do |buf|
            decompress_into(src, buf, max_decompressed_bytes)
            buf.to_gc_bytes
          end
        end
      end

      # Bounded Gzip compression/decompression helper preventing zip bombs.
      # Uses Crystal stdlib `Compress::Gzip::Writer` for compression while
      # keeping bounded incremental streaming inflate for `max_decompressed_bytes`
      # and multi-member RFC 1952 gRPC payloads.

      # :nodoc:
      module Gzip
        extend self

        MAX_POOLED_STREAMS = 16
        COMPRESSION_LEVEL  =  1

        @@inflate_mutex = Sync::Mutex.new
        @@inflates = Array(Pointer(LibZ::ZStream)).new(MAX_POOLED_STREAMS)

        def compress_into(src : Bytes, buf : NativeByteBuffer) : Nil
          Compress::Gzip::Writer.open(buf, level: COMPRESSION_LEVEL) do |gz|
            gz.write(src) unless src.empty?
          end
        rescue ex : Compress::Gzip::Error | Compress::Deflate::Error | IO::Error
          raise Error.new(ex.message)
        end

        def with_compressed(src : Bytes, & : Bytes -> T) : T forall T
          BufferPool.with_buffer do |buf|
            compress_into(src, buf)
            yield buf.to_slice
          end
        end

        def compress(src : Bytes) : Bytes
          io = IO::Memory.new
          Compress::Gzip::Writer.open(io, level: COMPRESSION_LEVEL) do |gz|
            gz.write(src) unless src.empty?
          end
          io.to_slice
        rescue ex : Compress::Gzip::Error | Compress::Deflate::Error | IO::Error
          raise Error.new(ex.message)
        end

        def decompress_into(
          src : Bytes,
          buf : NativeByteBuffer,
          max_decompressed_bytes : Int32 = DEFAULT_MAX_DECOMPRESSED_BYTES,
        ) : Nil
          return if src.empty?
          stream = checkout_inflate
          reusable = false
          begin
            stream.value.next_in = src.to_unsafe
            stream.value.avail_in = src.size.to_u32
            total = 0_i64

            loop do
              out_slice = buf.writable_slice(16_384)
              chunk_cap = out_slice.size
              rem = max_decompressed_bytes.to_i64 - total + 1_i64
              if rem < chunk_cap.to_i64
                chunk_cap = Math.max(1, rem.to_i32)
              end
              stream.value.next_out = out_slice.to_unsafe
              stream.value.avail_out = chunk_cap.to_u32

              ret = LibZ.inflate(stream, LibZ::Flush::NO_FLUSH)
              produced = chunk_cap - stream.value.avail_out.to_i32
              if produced > 0
                total += produced.to_i64
                if total > max_decompressed_bytes.to_i64
                  raise MessageTooLargeError.new(
                    "Decompressed gzip gRPC payload exceeds max_decompressed_bytes (#{max_decompressed_bytes})"
                  )
                end
                buf.advance(produced)
              end

              case ret
              when LibZ::Error::STREAM_END
                if stream.value.avail_in > 0_u32
                  reset_ret = LibZReset.inflate_reset(stream)
                  raise Error.new("Invalid gzip gRPC payload: #{reset_ret}") unless reset_ret.ok?
                else
                  reusable = true
                  break
                end
              when LibZ::Error::OK
                if stream.value.avail_in == 0_u32 && produced == 0
                  raise Error.new("Invalid gzip gRPC payload: truncated gzip stream")
                end
              when LibZ::Error::BUF_ERROR
                if stream.value.avail_out != 0_u32
                  raise Error.new("Invalid gzip gRPC payload: truncated gzip stream")
                end
              else
                msg = stream.value.msg.null? ? ret.to_s : String.new(stream.value.msg)
                raise Error.new("Invalid gzip gRPC payload: #{msg}")
              end
            end
          ensure
            checkin_inflate(stream, reusable)
          end
        end

        def with_decompressed(
          src : Bytes,
          max_decompressed_bytes : Int32 = DEFAULT_MAX_DECOMPRESSED_BYTES,
          & : Bytes -> T
        ) : T forall T
          return yield Bytes.empty if src.empty?
          BufferPool.with_buffer do |buf|
            decompress_into(src, buf, max_decompressed_bytes)
            yield buf.to_slice
          end
        end

        def decompress(src : Bytes, max_decompressed_bytes : Int32 = DEFAULT_MAX_DECOMPRESSED_BYTES) : Bytes
          return Bytes.empty if src.empty?
          BufferPool.with_buffer do |buf|
            decompress_into(src, buf, max_decompressed_bytes)
            buf.to_gc_bytes
          end
        end

        private def checkout_inflate : Pointer(LibZ::ZStream)
          ptr = @@inflate_mutex.synchronize { @@inflates.pop? }
          if ptr
            ret = LibZReset.inflate_reset(ptr)
            return ptr if ret.ok?
            LibZ.inflateEnd(ptr)
            LibC.free(ptr.as(Void*))
          end
          raw = LibC.malloc(LibC::SizeT.new(sizeof(LibZ::ZStream)))
          raise Error.new("Failed to allocate zlib inflate stream") if raw.null?
          Intrinsics.memset(raw, 0_u8, sizeof(LibZ::ZStream).to_u64, false)
          stream = raw.as(Pointer(LibZ::ZStream))
          ret = LibZ.inflateInit2(stream, LibZ::MAX_BITS + 16, LibZ.zlibVersion, sizeof(LibZ::ZStream))
          unless ret.ok?
            LibC.free(stream.as(Void*))
            raise Error.new("zlib inflateInit2 failed: #{ret}")
          end
          stream
        end

        private def checkin_inflate(stream : Pointer(LibZ::ZStream), reusable : Bool) : Nil
          if reusable
            pooled = @@inflate_mutex.synchronize do
              if @@inflates.size < MAX_POOLED_STREAMS
                @@inflates << stream
                true
              else
                false
              end
            end
            return if pooled
          end
          LibZ.inflateEnd(stream)
          LibC.free(stream.as(Void*))
        end
      end

      # :nodoc:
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

      # :nodoc:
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

            # Shortest HPACK Huffman code is 5 bits -> max 1.6x expansion (256 -> 409 <= 512 bytes).
            if bytes.size <= 256
              stack_buf = uninitialized UInt8[512]
              len = decode_into_ptr(bytes, stack_buf.to_unsafe)
              return String.new(stack_buf.to_unsafe, len)
            end

            BufferPool.with_buffer(bytes.size * 2) do |buf|
              decode_into_buf(bytes, buf)
              String.new(buf.to_slice)
            end
          end

          private def decode_into_ptr(bytes : Bytes, dst : Pointer(UInt8)) : Int32
            out_pos = 0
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
                raise CompressionError.new("Invalid HPACK Huffman code") if next_idx < 0

                next_node = TRIE[next_idx]
                if next_node.sym >= 0_i16
                  dst[out_pos] = next_node.sym.to_u8
                  out_pos += 1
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
                raise CompressionError.new("Invalid HPACK Huffman EOS padding")
              end
            end

            out_pos
          end

          private def decode_into_buf(bytes : Bytes, buf : NativeByteBuffer) : Nil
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
                raise CompressionError.new("Invalid HPACK Huffman code") if next_idx < 0

                next_node = TRIE[next_idx]
                if next_node.sym >= 0_i16
                  buf.write_byte(next_node.sym.to_u8)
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
                raise CompressionError.new("Invalid HPACK Huffman EOS padding")
              end
            end
          end

          def encode(str : String) : Bytes
            bytes = str.to_slice
            return Bytes.empty if bytes.empty?

            # Longest HPACK Huffman code is 30 bits (<= 4 bytes/input byte -> 128 * 4 = 512).
            if bytes.size <= 128
              stack_buf = uninitialized UInt8[512]
              out_pos = 0
              acc = 0_u64
              nbits = 0

              bytes.each do |b|
                code = CODES[b].to_u64
                len = BIT_LENGTHS[b].to_i32
                acc = (acc << len) | code
                nbits += len
                while nbits >= 8
                  nbits -= 8
                  stack_buf[out_pos] = ((acc >> nbits) & 0xFF_u64).to_u8
                  out_pos += 1
                end
              end

              if nbits > 0
                pad = 8 - nbits
                stack_buf[out_pos] = (((acc << pad) | ((1_u64 << pad) - 1_u64)) & 0xFF_u64).to_u8
                out_pos += 1
              end

              result = Bytes.new(out_pos)
              Intrinsics.memcpy(result.to_unsafe.as(Void*), stack_buf.to_unsafe.as(Void*), out_pos.to_u64, false)
              return result
            end

            BufferPool.with_buffer(bytes.size) do |buf|
              acc = 0_u64
              nbits = 0

              bytes.each do |b|
                code = CODES[b].to_u64
                len = BIT_LENGTHS[b].to_i32
                acc = (acc << len) | code
                nbits += len
                while nbits >= 8
                  nbits -= 8
                  buf.write_byte(((acc >> nbits) & 0xFF_u64).to_u8)
                end
              end

              if nbits > 0
                pad = 8 - nbits
                buf.write_byte((((acc << pad) | ((1_u64 << pad) - 1_u64)) & 0xFF_u64).to_u8)
              end

              buf.to_gc_bytes
            end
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
            list_size = 0
            while pos < total
              b = ptr[pos]
              pos += 1
              if (b & 0x80_u8) != 0_u8
                # Indexed Header Field (Section 6.1)
                idx, pos = Hpack.read_int_ptr(ptr, pos, total, b, 7)
                name, val = lookup!(idx)
              elsif (b & 0x40_u8) != 0_u8
                # Literal Header Field with Incremental Indexing (Section 6.2.1)
                idx, pos = Hpack.read_int_ptr(ptr, pos, total, b, 6)
                name, val, pos = read_literal(ptr, pos, total, idx)
                insert(name, val)
              elsif (b & 0xE0_u8) == 0x20_u8
                # Dynamic Table Size Update (Section 6.3)
                new_size, pos = Hpack.read_int_ptr(ptr, pos, total, b, 5)
                if new_size > HPACK_TABLE_SIZE
                  raise CompressionError.new("HPACK dynamic table size update #{new_size} exceeds #{HPACK_TABLE_SIZE}")
                end
                update_max_table_size(new_size)
                next
              else
                # Literal without Indexing (0x00, Section 6.2.2) or Never Indexed (0x10, Section 6.2.3)
                idx, pos = Hpack.read_int_ptr(ptr, pos, total, b, 4)
                name, val, pos = read_literal(ptr, pos, total, idx)
              end

              list_size += name.bytesize + val.bytesize + 32
              if list_size > MAX_HEADER_LIST_BYTES
                raise ResourceLimitError.new("HTTP/2 header list exceeds #{MAX_HEADER_LIST_BYTES} bytes")
              end
              result[name] = val unless name.empty?
            end
            result
          end

          private def read_literal(ptr : Pointer(UInt8), pos : Int32, total : Int32, idx : Int32) : {String, String, Int32}
            if idx == 0
              name, pos = Hpack.read_hpack_string_ptr(ptr, pos, total)
            else
              name = lookup!(idx)[0]
            end
            val, pos = Hpack.read_hpack_string_ptr(ptr, pos, total)
            {name, val, pos}
          end

          private def lookup!(index : Int32) : {String, String}
            lookup(index) || raise CompressionError.new("Invalid HPACK header table index: #{index}")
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

        def encode_headers_into(headers : Array({String, String}), io : IO) : Nil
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
        end

        def with_encoded_headers(headers : Array({String, String}), & : Bytes -> T) : T forall T
          BufferPool.with_buffer(256) do |buf|
            encode_headers_into(headers, buf)
            yield buf.to_slice
          end
        end

        def encode_headers(headers : Array({String, String})) : Bytes
          BufferPool.with_buffer(256) do |buf|
            encode_headers_into(headers, buf)
            buf.to_gc_bytes
          end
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
          when 20
            s = Slice.new(ptr, 20)
            return "grpc-accept-encoding" if s == "grpc-accept-encoding".to_slice
            return "identity, gzip, zstd" if s == "identity, gzip, zstd".to_slice
          when 42
            s = Slice.new(ptr, 42)
            return "/arrow.flight.protocol.FlightService/DoGet" if s == "/arrow.flight.protocol.FlightService/DoGet".to_slice
            return "/arrow.flight.protocol.FlightService/DoPut" if s == "/arrow.flight.protocol.FlightService/DoPut".to_slice
          when 45
            s = Slice.new(ptr, 45)
            return "/arrow.flight.protocol.FlightService/DoAction" if s == "/arrow.flight.protocol.FlightService/DoAction".to_slice
          when 46
            s = Slice.new(ptr, 46)
            return "/arrow.flight.protocol.FlightService/Handshake" if s == "/arrow.flight.protocol.FlightService/Handshake".to_slice
            return "/arrow.flight.protocol.FlightService/GetSchema" if s == "/arrow.flight.protocol.FlightService/GetSchema".to_slice
          when 48
            s = Slice.new(ptr, 48)
            return "/arrow.flight.protocol.FlightService/ListFlights" if s == "/arrow.flight.protocol.FlightService/ListFlights".to_slice
          when 50
            s = Slice.new(ptr, 50)
            return "/arrow.flight.protocol.FlightService/GetFlightInfo" if s == "/arrow.flight.protocol.FlightService/GetFlightInfo".to_slice
          end
          nil
        end

        def read_hpack_string_ptr(ptr : Pointer(UInt8), pos : Int32, total : Int32) : {String, Int32}
          raise CompressionError.new("Unexpected EOF in HPACK string") if pos >= total
          first = ptr[pos]
          pos += 1
          huffman = (first & 0x80_u8) != 0_u8
          len, pos = read_int_ptr(ptr, pos, total, first, 7)
          return {"", pos} if len == 0
          raise CompressionError.new("Unexpected EOF in HPACK string") if len > total - pos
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

          acc = val.to_i64
          m = 0
          loop do
            raise CompressionError.new("Unexpected EOF in HPACK integer") if pos >= total
            b = ptr[pos]
            pos += 1
            raise CompressionError.new("HPACK integer overflow") if m > 28
            acc += (b & 0x7F_u8).to_i64 << m
            break if (b & 0x80_u8) == 0_u8
            m += 7
          end
          raise CompressionError.new("HPACK integer overflow") if acc > Int32::MAX.to_i64
          {acc.to_i32, pos}
        end

        def read_hpack_string(io : IO) : String
          first = io.read_byte || raise CompressionError.new("Unexpected EOF in HPACK string")
          huffman = (first & 0x80_u8) != 0_u8
          len = read_int(io, first, 7)
          return "" if len == 0
          if len <= 512
            stack_buf = uninitialized UInt8[512]
            slice = stack_buf.to_slice[0, len]
            io.read_fully(slice)
            return huffman ? Huffman.decode(slice) : String.new(slice)
          end
          BufferPool.with_buffer(len) do |buf|
            slice = buf.writable_slice(len)[0, len]
            io.read_fully(slice)
            huffman ? Huffman.decode(slice) : String.new(slice)
          end
        end

        def read_int(io : IO, first : UInt8, prefix_bits : Int32) : Int32
          max_prefix = (1 << prefix_bits) - 1
          val = (first & max_prefix.to_u8).to_i32
          return val if val < max_prefix

          acc = val.to_i64
          m = 0
          loop do
            b = io.read_byte || raise CompressionError.new("Unexpected EOF in HPACK integer")
            raise CompressionError.new("HPACK integer overflow") if m > 28
            acc += (b & 0x7F_u8).to_i64 << m
            break if (b & 0x80_u8) == 0_u8
            m += 7
          end
          raise CompressionError.new("HPACK integer overflow") if acc > Int32::MAX.to_i64
          acc.to_i32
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

      # :nodoc:
      def self.parse_settings(payload : Bytes) : Array({UInt16, UInt32})
        unless payload.size % 6 == 0
          raise FrameSizeError.new("SETTINGS payload size #{payload.size} is not a multiple of 6")
        end
        if payload.size > MAX_SETTINGS_ENTRIES * 6
          raise ResourceLimitError.new("SETTINGS frame with #{payload.size // 6} entries")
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

      # :nodoc:
      def self.parse_window_update(payload : Bytes) : UInt32
        unless payload.size == 4
          raise FrameSizeError.new("WINDOW_UPDATE payload size must be 4, got #{payload.size}")
        end
        IO::ByteFormat::BigEndian.decode(UInt32, payload) & 0x7FFF_FFFF_u32
      end

      # :nodoc:
      def self.validate_ping(frame : Frame) : Nil
        raise FrameSizeError.new("PING payload size must be 8, got #{frame.payload.size}") unless frame.payload.size == 8
      end

      # :nodoc:
      def self.parse_rst_stream(payload : Bytes) : UInt32
        unless payload.size == 4
          raise FrameSizeError.new("RST_STREAM payload size must be 4, got #{payload.size}")
        end
        IO::ByteFormat::BigEndian.decode(UInt32, payload)
      end

      # :nodoc:
      def self.write_frame_header_unflushed(io : IO, type : UInt8, flags : UInt8, stream_id : UInt32, len : Int32) : Nil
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
      end

      # :nodoc:
      def self.write_frame_unflushed(io : IO, type : UInt8, flags : UInt8, stream_id : UInt32, payload : Bytes) : Nil
        write_frame_header_unflushed(io, type, flags, stream_id, payload.size)
        io.write(payload) unless payload.empty?
      end

      # :nodoc:
      def self.write_frame_two_parts_unflushed(
        io : IO,
        type : UInt8,
        flags : UInt8,
        stream_id : UInt32,
        part1 : Bytes,
        part2 : Bytes,
      ) : Nil
        write_frame_header_unflushed(io, type, flags, stream_id, part1.size + part2.size)
        io.write(part1) unless part1.empty?
        io.write(part2) unless part2.empty?
      end

      # :nodoc:
      def self.write_frame(io : IO, type : UInt8, flags : UInt8, stream_id : UInt32, payload : Bytes) : Nil
        write_frame_unflushed(io, type, flags, stream_id, payload)
        io.flush
      end

      # :nodoc:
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

      # Zero-GC-allocation frame reader backed by a growable off-GC `NativeByteBuffer`.
      # The returned `Frame.payload` aliases `scratch` and is valid only until the
      # next read into `scratch` or checkin/free of `scratch`.
      def self.read_frame_into(
        io : IO,
        scratch : NativeByteBuffer,
        max_frame_size : Int32 = MAX_MAX_FRAME_SIZE.to_i32,
        activity : ConnectionActivity? = nil,
      ) : Frame?
        hdr = uninitialized UInt8[9]
        n = io.read(hdr.to_slice)
        return nil if n == 0
        activity.try(&.begin_frame)
        io.read_fully(hdr.to_slice[n..]) if n < 9

        len = (hdr[0].to_i32 << 16) | (hdr[1].to_i32 << 8) | hdr[2].to_i32
        if len > max_frame_size
          raise FrameSizeError.new("HTTP/2 frame length #{len} exceeds SETTINGS_MAX_FRAME_SIZE (#{max_frame_size})")
        end
        type = hdr[3]
        flags = hdr[4]
        sid = ((hdr[5].to_u32 & 0x7F_u32) << 24) | (hdr[6].to_u32 << 16) | (hdr[7].to_u32 << 8) | hdr[8].to_u32

        if len == 0
          activity.try(&.end_frame)
          return Frame.new(type, flags, sid, Bytes.empty)
        end

        scratch.clear
        dst = scratch.writable_slice(len)[0, len]
        rest = dst
        until rest.empty?
          n = io.read(rest)
          raise IO::EOFError.new if n == 0
          rest += n
          activity.try(&.touch)
        end
        scratch.advance(len)
        activity.try(&.end_frame)
        Frame.new(type, flags, sid, dst)
      end

      # :nodoc:
      def self.write_settings(
        io : IO,
        initial_window : UInt32 = DEFAULT_LOCAL_WINDOW,
        header_table_size : UInt32 = 4096_u32,
        max_concurrent_streams : UInt32? = DEFAULT_MAX_CONCURRENT_STREAMS,
        max_frame_size : UInt32? = nil,
      ) : Nil
        buf = uninitialized UInt8[24]
        pos = 0
        IO::ByteFormat::BigEndian.encode(SETTINGS_HEADER_TABLE_SIZE, buf.to_slice[pos, 2])
        IO::ByteFormat::BigEndian.encode(header_table_size, buf.to_slice[pos + 2, 4])
        pos += 6
        if mcs = max_concurrent_streams
          IO::ByteFormat::BigEndian.encode(SETTINGS_MAX_CONCURRENT_STREAMS, buf.to_slice[pos, 2])
          IO::ByteFormat::BigEndian.encode(mcs, buf.to_slice[pos + 2, 4])
          pos += 6
        end
        IO::ByteFormat::BigEndian.encode(SETTINGS_INITIAL_WINDOW, buf.to_slice[pos, 2])
        IO::ByteFormat::BigEndian.encode(initial_window, buf.to_slice[pos + 2, 4])
        pos += 6
        if mfs = max_frame_size
          clamped = mfs.clamp(MIN_MAX_FRAME_SIZE, MAX_MAX_FRAME_SIZE)
          IO::ByteFormat::BigEndian.encode(SETTINGS_MAX_FRAME_SIZE, buf.to_slice[pos, 2])
          IO::ByteFormat::BigEndian.encode(clamped, buf.to_slice[pos + 2, 4])
          pos += 6
        end
        write_frame(io, FRAME_SETTINGS, 0_u8, 0_u32, buf.to_slice[0, pos])
      end

      # :nodoc:
      def self.write_settings_ack(io : IO) : Nil
        write_frame(io, FRAME_SETTINGS, FLAG_ACK, 0_u32, Bytes.empty)
      end

      # :nodoc:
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

      # :nodoc:
      def self.write_rst_stream(io : IO, stream_id : UInt32, error_code : UInt32 = ERR_CANCEL) : Nil
        buf = uninitialized UInt8[4]
        IO::ByteFormat::BigEndian.encode(error_code, buf.to_slice)
        write_frame(io, FRAME_RST_STREAM, 0_u8, stream_id, buf.to_slice)
      end

      # :nodoc:
      def self.write_goaway(
        io : IO,
        last_stream_id : UInt32 = 0_u32,
        error_code : UInt32 = ERR_NO_ERROR,
        debug : Bytes = Bytes.empty,
      ) : Nil
        hdr = uninitialized UInt8[8]
        IO::ByteFormat::BigEndian.encode(last_stream_id & 0x7FFF_FFFF_u32, hdr.to_slice[0, 4])
        IO::ByteFormat::BigEndian.encode(error_code, hdr.to_slice[4, 4])
        write_frame_two_parts_unflushed(io, FRAME_GOAWAY, 0_u8, 0_u32, hdr.to_slice, debug)
        io.flush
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

        framed = Bytes.new(framed_size(body.size))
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

      # :nodoc:
      class ConnectionWriter
        getter write_timeout : Time::Span?

        @io : IO
        @write_mutex = Sync::Mutex.new
        @fc_mutex = Sync::Mutex.new
        @conn_send_window : Int64 = RFC_INITIAL_WINDOW_SIZE
        @peer_initial_window : Int64 = RFC_INITIAL_WINDOW_SIZE
        @peer_max_frame_size : Int32 = MIN_MAX_FRAME_SIZE.to_i32
        @peer_max_concurrent_streams : UInt32 = UInt32::MAX
        @stream_windows = {} of UInt32 => Int64
        @reset_streams = Set(UInt32).new
        # Streams whose deadline has passed: only their trailers may still be sent.
        @expired_streams = Set(UInt32).new
        @waiters = [] of Channel(Nil)
        @closed = Atomic(Bool).new(false)
        @control_mutex = Sync::Mutex.new
        @control_buf = IO::Memory.new(256)
        @control_spare = IO::Memory.new(256)
        @control_notify = Channel(Nil).new(1)
        @control_fiber_started = false
        @control_writing = false
        @settings_pending = false
        # Last value of each peer setting that is not in effect yet.
        @pending_settings = {} of UInt16 => UInt32
        # Invoked after peer SETTINGS took effect.
        property on_settings_applied : Proc(Nil)? = nil
        @open_streams = Set(UInt32).new

        # Number of registered streams on which this side has not yet sent END_STREAM trailers.
        def open_stream_count : Int32
          @fc_mutex.synchronize { @open_streams.size }
        end

        def initialize(@io : IO, @write_timeout : Time::Span? = nil)
        end

        # Queues a control frame (SETTINGS/PING ACK, WINDOW_UPDATE, RST_STREAM, GOAWAY) for the
        # connection's control-writer fiber.
        #
        # Connection reader fibers MUST use this instead of the synchronous `write_*` methods:
        # a reader that blocks on the write mutex or on a full socket stops draining its peer,
        # and two such peers with traffic in both directions deadlock each other.
        def enqueue_control(& : IO ->) : Nil
          start_fiber = false
          @control_mutex.synchronize do
            return if @closed.get
            yield @control_buf
            if @control_buf.bytesize > MAX_PENDING_CONTROL_BYTES
              raise ResourceLimitError.new("Peer is not reading HTTP/2 control frames")
            end
            unless @control_fiber_started
              @control_fiber_started = true
              start_fiber = true
            end
          end
          spawn(name: "flight-control-writer") { run_control_writer } if start_fiber
          select
          when @control_notify.send(nil)
          else
          end
        rescue Channel::ClosedError
          # Connection closed concurrently
        end

        def enqueue_window_update(stream_id : UInt32, increment : UInt32) : Nil
          enqueue_control { |io| H2Grpc.write_window_update(io, stream_id, increment) }
        end

        def enqueue_ping_ack(payload : Bytes) : Nil
          enqueue_control { |io| H2Grpc.write_frame(io, FRAME_PING, FLAG_ACK, 0_u32, payload) }
        end

        # Asks the peer for a PING ACK, which any live peer sends.
        def enqueue_ping(payload : Bytes) : Nil
          enqueue_control { |io| H2Grpc.write_frame(io, FRAME_PING, 0_u8, 0_u32, payload) }
        end

        def enqueue_rst_stream(stream_id : UInt32, error_code : UInt32) : Nil
          enqueue_control { |io| H2Grpc.write_rst_stream(io, stream_id, error_code) }
        end

        # Queues a final `GOAWAY` and gives it `timeout` to reach the socket, so closing a
        # connection never hangs behind a peer that stopped reading.
        def goaway_and_drain(last_stream_id : UInt32, error_code : UInt32, timeout : Time::Span = 100.milliseconds) : Nil
          enqueue_control { |io| H2Grpc.write_goaway(io, last_stream_id, error_code) }
          deadline = Time.instant + timeout
          until @closed.get || @control_mutex.synchronize { @control_buf.bytesize == 0 && !@control_writing }
            break if Time.instant >= deadline
            sleep 100.microseconds
          end
        rescue ResourceLimitError
          # The control queue is already backlogged: the peer would not read the GOAWAY either
        end

        # Invoked once when a socket write fails: the outbound frame may be truncated, so the
        # transport is unusable and its owner must close it.
        property on_broken : Proc(Nil)? = nil

        private def locked_write(&) : Nil
          @write_mutex.synchronize { yield }
        rescue ex : IO::Error | OpenSSL::SSL::Error
          unless @closed.get
            close
            @on_broken.try(&.call)
          end
          raise ex
        end

        private def run_control_writer : Nil
          while @control_notify.receive?.nil? && !@closed.get
            settings : Array({UInt16, UInt32})? = nil
            batch = @control_mutex.synchronize do
              pending = @control_buf
              next nil if pending.bytesize == 0
              if @settings_pending
                @settings_pending = false
                settings = @pending_settings.to_a
                @pending_settings.clear
              end
              @control_buf = @control_spare
              @control_spare = pending
              @control_writing = true
              pending
            end
            next unless batch
            locked_write do
              settings.try { |entries| on_peer_settings(entries) }
              @io.write(batch.to_slice)
              @io.flush
            end
            @on_settings_applied.try(&.call) if settings
            @control_mutex.synchronize do
              batch.clear
              @control_writing = false
            end
          end
        rescue IO::Error | OpenSSL::SSL::Error
          # The connection reader observes the broken transport and tears the connection down.
        rescue ex : FlowControlError | ProtocolError
          close
          @on_broken.try(&.call)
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
          @control_notify.close
        end

        def register_stream(stream_id : UInt32) : Nil
          @fc_mutex.synchronize do
            @stream_windows[stream_id] ||= @peer_initial_window
            @open_streams.add(stream_id)
            @reset_streams.delete(stream_id)
          end
        end

        def stream_reset?(stream_id : UInt32) : Bool
          @fc_mutex.synchronize { @reset_streams.includes?(stream_id) }
        end

        def finish_stream(stream_id : UInt32) : Nil
          @fc_mutex.synchronize do
            @open_streams.delete(stream_id)
            @reset_streams.delete(stream_id)
            @expired_streams.delete(stream_id)
            # A fiber may still be waiting for the stream's window
            wake_waiters_locked if @stream_windows.delete(stream_id)
          end
        end

        def on_stream_reset(stream_id : UInt32) : Nil
          @fc_mutex.synchronize do
            # Late frames for finished streams must not accumulate per-stream state.
            return unless @stream_windows.delete(stream_id)
            @open_streams.delete(stream_id)
            @reset_streams.add(stream_id)
            wake_waiters_locked
          end
        end

        # Makes whoever sends messages on `stream_id`, or waits to, fail with a `TimeoutError`.
        def expire_stream(stream_id : UInt32) : Nil
          @fc_mutex.synchronize do
            return unless @stream_windows.has_key?(stream_id)
            @expired_streams.add(stream_id)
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
              return unless cur = @stream_windows[stream_id]?
              new_win = cur + increment.to_i64
              if new_win > MAX_WINDOW_SIZE
                raise FlowControlError.new("Stream #{stream_id} send window overflow: #{new_win}")
              end
              @stream_windows[stream_id] = new_win
            end
            wake_waiters_locked
          end
        end

        # Validates peer SETTINGS and queues them to be applied and acknowledged by the
        # control-writer fiber (see `#write_segments`).
        def enqueue_peer_settings(entries : Array({UInt16, UInt32})) : Nil
          entries.each do |id, val|
            case id
            when SETTINGS_INITIAL_WINDOW
              if val.to_i64 > MAX_WINDOW_SIZE
                raise FlowControlError.new("SETTINGS_INITIAL_WINDOW_SIZE exceeds 2^31-1: #{val}")
              end
            when SETTINGS_MAX_FRAME_SIZE
              if val < MIN_MAX_FRAME_SIZE || val > MAX_MAX_FRAME_SIZE
                raise ProtocolError.new("Invalid peer SETTINGS_MAX_FRAME_SIZE: #{val}")
              end
            end
          end
          enqueue_control do |io|
            entries.each do |id, val|
              case id
              when SETTINGS_INITIAL_WINDOW, SETTINGS_MAX_FRAME_SIZE, SETTINGS_MAX_CONCURRENT_STREAMS
                @pending_settings[id] = val
              end
            end
            # Applied even if none of the entries matters: they tell a client that the server is there
            @settings_pending = true
            H2Grpc.write_settings_ack(io)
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
          locked_write do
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
          locked_write do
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
          locked_write { H2Grpc.write_settings_ack(@io) }
        end

        def write_ping_ack(payload : Bytes) : Nil
          locked_write { H2Grpc.write_frame(@io, FRAME_PING, FLAG_ACK, 0_u32, payload) }
        end

        def write_window_update(stream_id : UInt32, increment : UInt32) : Nil
          return if increment == 0_u32
          locked_write { H2Grpc.write_window_update(@io, stream_id, increment) }
        end

        def write_rst_stream(stream_id : UInt32, error_code : UInt32 = ERR_CANCEL) : Nil
          locked_write { H2Grpc.write_rst_stream(@io, stream_id, error_code) }
        end

        def write_goaway(
          last_stream_id : UInt32 = 0_u32,
          error_code : UInt32 = ERR_NO_ERROR,
          debug : Bytes = Bytes.empty,
        ) : Nil
          locked_write { H2Grpc.write_goaway(@io, last_stream_id, error_code, debug) }
        end

        # Writes HEADERS (splitting into CONTINUATION frames if exceeding peer max_frame_size).
        def write_headers(stream_id : UInt32, header_block : Bytes, end_stream : Bool = false) : Nil
          max_sz = peer_max_frame_size
          locked_write do
            write_headers_locked(stream_id, header_block, end_stream, max_sz)
            @io.flush
          end
        end

        # Writes HEADERS + a single gRPC message atomically in one flushed TCP write
        # (fast path for unary/DoGet requests and response headers + schema).
        #
        # Without `wait`, returns `false` instead of waiting for flow-control window: the message is
        # still to be sent then, the HEADERS are not.
        def write_headers_and_grpc_message(
          stream_id : UInt32,
          header_block : Bytes,
          proto_bytes : Bytes,
          end_stream : Bool = false,
          compression : String? = nil,
          wait : Bool = true,
        ) : Bool
          sent = false
          with_prepared_grpc_body(proto_bytes, compression) do |compressed_flag, body|
            total_len = H2Grpc.framed_size(body.size)
            locked_write do
              write_headers_locked(stream_id, header_block, false, peer_max_frame_size)
              if try_reserve_send_window_exact(stream_id, total_len)
                grpc_hdr = uninitialized UInt8[5]
                grpc_hdr[0] = compressed_flag
                IO::ByteFormat::BigEndian.encode(body.size.to_u32, grpc_hdr.to_slice[1, 4])
                data_flags = end_stream ? FLAG_END_STREAM : 0_u8
                H2Grpc.write_frame_two_parts_unflushed(@io, FRAME_DATA, data_flags, stream_id, grpc_hdr.to_slice, body)
                sent = true
              end
              @io.flush
            end
            # Fallback when payload exceeds peer_max_frame_size or available flow-control window
            write_grpc_body(stream_id, compressed_flag, body, end_stream: end_stream) if !sent && wait
          end
          sent || wait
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
          with_prepared_grpc_body(proto_bytes, compression) do |compressed_flag, body|
            total_len = H2Grpc.framed_size(body.size)
            sent = false
            locked_write do
              max_sz = peer_max_frame_size
              write_headers_locked(stream_id, resp_headers, false, max_sz)
              if try_reserve_send_window_exact(stream_id, total_len)
                grpc_hdr = uninitialized UInt8[5]
                grpc_hdr[0] = compressed_flag
                IO::ByteFormat::BigEndian.encode(body.size.to_u32, grpc_hdr.to_slice[1, 4])
                H2Grpc.write_frame_two_parts_unflushed(@io, FRAME_DATA, 0_u8, stream_id, grpc_hdr.to_slice, body)
                write_headers_locked(stream_id, trailers, true, max_sz)
                sent = true
              end
              @io.flush
            end
            next if sent
            write_grpc_body(stream_id, compressed_flag, body, end_stream: false)
            write_headers(stream_id, trailers, end_stream: true)
          end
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
          owned_bufs : Array(NativeByteBuffer)? = nil
          begin
            prepared = Array({UInt8, Bytes}).new(proto_messages.size) do |i|
              cflag, body, owned = prepare_grpc_body_pooled(proto_messages[i], compression)
              if owned
                list = owned_bufs ||= Array(NativeByteBuffer).new(proto_messages.size)
                list << owned
              end
              {cflag, body}
            end
            total_data = 0_i64
            largest = 0
            prepared.each do |_, body|
              framed = H2Grpc.framed_size(body.size)
              largest = Math.max(largest, framed)
              total_data += framed
            end

            sent = false
            locked_write do
              max_sz = peer_max_frame_size
              write_headers_locked(stream_id, resp_headers, false, max_sz)
              if try_reserve_send_window_exact(stream_id, total_data, largest)
                grpc_hdr = uninitialized UInt8[5]
                prepared.each do |cflag, body|
                  grpc_hdr[0] = cflag
                  IO::ByteFormat::BigEndian.encode(body.size.to_u32, grpc_hdr.to_slice[1, 4])
                  H2Grpc.write_frame_two_parts_unflushed(@io, FRAME_DATA, 0_u8, stream_id, grpc_hdr.to_slice, body)
                end
                write_headers_locked(stream_id, trailers, true, max_sz)
                sent = true
              end
              @io.flush
            end
            return if sent

            # Fallback: stream individually with full flow control
            prepared.each do |cflag, body|
              write_grpc_body(stream_id, cflag, body, end_stream: false)
            end
            write_headers(stream_id, trailers, end_stream: true)
          ensure
            owned_bufs.try(&.each { |b| BufferPool.checkin(b) })
          end
        end

        # Writes a `FlightData(data_header, data_body)` protobuf gRPC message directly
        # over flow-controlled DATA frames WITHOUT allocating a `FlightData#to_proto`
        # GC buffer (zero-copy when uncompressed, pooled off-GC buffer when compressed).
        def write_flight_data_message(
          stream_id : UInt32,
          data_header : Bytes,
          data_body : Bytes,
          end_stream : Bool = false,
          compression : String? = nil,
          app_metadata : Bytes = Bytes.empty,
        ) : Nil
          if compression.nil? || compression.empty? || compression == "identity"
            write_uncompressed_flight_data(stream_id, data_header, data_body, end_stream, app_metadata)
            return
          end

          # Assemble FlightData protobuf into pooled off-GC buffer, then compress into
          # a second pooled off-GC buffer (zero GC allocations).
          est = H2Grpc.framed_size(data_header.size.to_i64 + app_metadata.size + data_body.size + 24)
          BufferPool.with_buffer(est) do |proto_buf|
            encode_flight_data_proto_into(proto_buf, data_header, data_body, app_metadata)
            with_prepared_grpc_body(proto_buf.to_slice, compression) do |cflag, body|
              write_grpc_body(stream_id, cflag, body, end_stream: end_stream)
            end
            nil
          end
        end

        # Writes response HEADERS + a single `FlightData(data_header, data_body)` message
        # atomically in one flushed TCP write when it fits in the send window.
        def write_headers_and_flight_data_message(
          stream_id : UInt32,
          header_block : Bytes,
          data_header : Bytes,
          data_body : Bytes,
          end_stream : Bool = false,
          compression : String? = nil,
        ) : Nil
          if compression.nil? || compression.empty? || compression == "identity"
            tag2_buf = uninitialized UInt8[8]
            tag1000_buf = uninitialized UInt8[8]
            tag2_len, tag1000_len = encode_flight_data_tags(data_header.size, data_body.size, tag2_buf.to_slice, tag1000_buf.to_slice)
            total_len = H2Grpc.framed_size(tag2_len.to_i64 + data_header.size + tag1000_len + data_body.size)
            proto_len = total_len - 5
            sent = false
            locked_write do
              write_headers_locked(stream_id, header_block, false, peer_max_frame_size)
              if try_reserve_send_window_exact(stream_id, total_len)
                grpc_hdr = uninitialized UInt8[5]
                grpc_hdr[0] = 0_u8
                IO::ByteFormat::BigEndian.encode(proto_len.to_u32, grpc_hdr.to_slice[1, 4])
                write_flight_data_frame_locked(
                  end_stream ? FLAG_END_STREAM : 0_u8, stream_id, grpc_hdr.to_slice,
                  tag2_buf.to_slice[0, tag2_len], data_header,
                  tag1000_buf.to_slice[0, tag1000_len], data_body
                )
                sent = true
              end
              @io.flush
            end
            write_uncompressed_flight_data(stream_id, data_header, data_body, end_stream) unless sent
            return
          end

          est = H2Grpc.framed_size(data_header.size.to_i64 + data_body.size + 16)
          BufferPool.with_buffer(est) do |proto_buf|
            encode_flight_data_proto_into(proto_buf, data_header, data_body)
            write_headers_and_grpc_message(stream_id, header_block, proto_buf.to_slice, end_stream: end_stream, compression: compression)
            nil
          end
        end

        # Writes response HEADERS + multiple `FlightData(data_header, data_body)` messages +
        # trailer HEADERS(END_STREAM) in ONE flushed TCP write without allocating `FlightData#to_proto`.
        def write_multi_flight_data_response(
          stream_id : UInt32,
          resp_headers : Bytes,
          messages : Array({Bytes, Bytes}),
          trailers : Bytes,
          compression : String? = nil,
        ) : Nil
          if compression.nil? || compression.empty? || compression == "identity"
            total_data = 0_i64
            largest = 0
            tag2_buf = uninitialized UInt8[8]
            tag1000_buf = uninitialized UInt8[8]

            messages.each do |dh, db|
              t2, t1000 = encode_flight_data_tags(dh.size, db.size, tag2_buf.to_slice, tag1000_buf.to_slice)
              fl = H2Grpc.framed_size(t2.to_i64 + dh.size + t1000 + db.size)
              largest = Math.max(largest, fl)
              total_data += fl
            end

            sent = false
            locked_write do
              max_sz = peer_max_frame_size
              write_headers_locked(stream_id, resp_headers, false, max_sz)
              if try_reserve_send_window_exact(stream_id, total_data, largest)
                grpc_hdr = uninitialized UInt8[5]
                grpc_hdr[0] = 0_u8
                messages.each do |dh, db|
                  t2, t1000 = encode_flight_data_tags(dh.size, db.size, tag2_buf.to_slice, tag1000_buf.to_slice)
                  proto_len = t2 + dh.size + t1000 + db.size
                  IO::ByteFormat::BigEndian.encode(proto_len.to_u32, grpc_hdr.to_slice[1, 4])
                  write_flight_data_frame_locked(
                    0_u8, stream_id, grpc_hdr.to_slice,
                    tag2_buf.to_slice[0, t2], dh,
                    tag1000_buf.to_slice[0, t1000], db
                  )
                end
                write_headers_locked(stream_id, trailers, true, max_sz)
                sent = true
              end
              @io.flush
            end
            return if sent

            messages.each do |dh, db|
              write_uncompressed_flight_data(stream_id, dh, db, false)
            end
            write_headers(stream_id, trailers, end_stream: true)
            return
          end

          # Compressed path: assemble + compress each message into pooled off-GC buffers
          owned_bufs = Array(NativeByteBuffer).new(messages.size)
          begin
            proto_slices = Array(Bytes).new(messages.size)
            messages.each do |dh, db|
              buf = BufferPool.checkout(H2Grpc.framed_size(dh.size.to_i64 + db.size + 16))
              owned_bufs << buf
              encode_flight_data_proto_into(buf, dh, db)
              proto_slices << buf.to_slice
            end
            write_multi_grpc_response(stream_id, resp_headers, proto_slices, trailers, compression: compression)
          ensure
            owned_bufs.each { |b| BufferPool.checkin(b) }
          end
        end

        # Writes a gRPC length-prefixed message over flow-controlled DATA frames
        # without copying `proto_bytes` when uncompressed.
        def write_grpc_message(
          stream_id : UInt32,
          proto_bytes : Bytes,
          end_stream : Bool = false,
          compression : String? = nil,
        ) : Nil
          with_prepared_grpc_body(proto_bytes, compression) do |compressed_flag, body|
            write_grpc_body(stream_id, compressed_flag, body, end_stream: end_stream)
          end
        end

        private def write_varint_slice(value : UInt64, dst : Bytes, offset : Int32) : Int32
          v = value
          pos = offset
          loop do
            b = (v & 0x7F_u64).to_u8
            v >>= 7
            if v != 0_u64
              dst[pos] = b | 0x80_u8
              pos += 1
            else
              dst[pos] = b
              pos += 1
              break
            end
          end
          pos
        end

        private def encode_flight_data_tags(
          header_len : Int32,
          body_len : Int32,
          tag2_buf : Bytes,
          tag1000_buf : Bytes,
        ) : {Int32, Int32}
          t2 = 0
          if header_len > 0
            tag2_buf[0] = 0x12_u8 # (2 << 3) | WIRE_LEN(2)
            t2 = write_varint_slice(header_len.to_u64, tag2_buf, 1)
          end
          t1000 = 0
          if body_len > 0
            # (1000 << 3) | WIRE_LEN(2) = 8002 -> varint [0xC2, 0x3E]
            tag1000_buf[0] = 0xC2_u8
            tag1000_buf[1] = 0x3E_u8
            t1000 = write_varint_slice(body_len.to_u64, tag1000_buf, 2)
          end
          {t2, t1000}
        end

        # Tag and length of `FlightData.app_metadata` (field 3), or nothing if it is empty.
        private def encode_app_metadata_tag(len : Int32, buf : Bytes) : Bytes
          return Bytes.empty if len == 0
          buf[0] = 0x1A_u8 # (3 << 3) | WIRE_LEN(2)
          buf[0, write_varint_slice(len.to_u64, buf, 1)]
        end

        private def encode_flight_data_proto_into(
          buf : NativeByteBuffer,
          data_header : Bytes,
          data_body : Bytes,
          app_metadata : Bytes = Bytes.empty,
        ) : Nil
          tag2_buf = uninitialized UInt8[8]
          tag1000_buf = uninitialized UInt8[8]
          t2, t1000 = encode_flight_data_tags(data_header.size, data_body.size, tag2_buf.to_slice, tag1000_buf.to_slice)
          buf.write(tag2_buf.to_slice[0, t2]) if t2 > 0
          buf.write(data_header) unless data_header.empty?
          unless app_metadata.empty?
            tag3_buf = uninitialized UInt8[8]
            buf.write(encode_app_metadata_tag(app_metadata.size, tag3_buf.to_slice))
            buf.write(app_metadata)
          end
          buf.write(tag1000_buf.to_slice[0, t1000]) if t1000 > 0
          buf.write(data_body) unless data_body.empty?
        end

        private def write_flight_data_frame_locked(
          flags : UInt8,
          stream_id : UInt32,
          grpc_hdr : Bytes,
          tag2 : Bytes,
          data_header : Bytes,
          tag1000 : Bytes,
          data_body : Bytes,
        ) : Nil
          len = grpc_hdr.size + tag2.size + data_header.size + tag1000.size + data_body.size
          H2Grpc.write_frame_header_unflushed(@io, FRAME_DATA, flags, stream_id, len)
          @io.write(grpc_hdr)
          @io.write(tag2) unless tag2.empty?
          @io.write(data_header) unless data_header.empty?
          @io.write(tag1000) unless tag1000.empty?
          @io.write(data_body) unless data_body.empty?
        end

        private def write_uncompressed_flight_data(
          stream_id : UInt32,
          data_header : Bytes,
          data_body : Bytes,
          end_stream : Bool,
          app_metadata : Bytes = Bytes.empty,
        ) : Nil
          tag2_buf = uninitialized UInt8[8]
          tag3_buf = uninitialized UInt8[8]
          tag1000_buf = uninitialized UInt8[8]
          tag3 = encode_app_metadata_tag(app_metadata.size, tag3_buf.to_slice)
          t2, t1000 = encode_flight_data_tags(data_header.size, data_body.size, tag2_buf.to_slice, tag1000_buf.to_slice)
          tag2 = tag2_buf.to_slice[0, t2]
          tag1000 = tag1000_buf.to_slice[0, t1000]
          total = H2Grpc.framed_size(t2.to_i64 + data_header.size + tag3.size + app_metadata.size + t1000 + data_body.size)
          proto_len = total - 5

          grpc_hdr = uninitialized UInt8[5]
          grpc_hdr[0] = 0_u8
          IO::ByteFormat::BigEndian.encode(proto_len.to_u32, grpc_hdr.to_slice[1, 4])

          segments = StaticArray[grpc_hdr.to_slice, tag2, data_header, tag3, app_metadata, tag1000, data_body]
          write_segments(stream_id, segments.to_slice, total, end_stream)
        end

        # Streams the concatenation of `segments` (`total` bytes) as flow-controlled DATA frames
        # without copying them.
        #
        # Window reservation and the frame it pays for happen under one hold of the write mutex:
        # a peer SETTINGS change is applied and acknowledged under the same mutex, so no frame
        # sized by the old limits can follow the ACK.
        private def write_segments(stream_id : UInt32, segments : Slice(Bytes), total : Int32, end_stream : Bool) : Nil
          seg_idx = 0
          seg_off = 0
          remaining = total

          while remaining > 0
            chunk_len = 0
            locked_write do
              chunk_len = try_reserve_send_window(stream_id, remaining)
              if chunk_len == 0
                @io.flush
              else
                is_last = chunk_len == remaining
                H2Grpc.write_frame_header_unflushed(
                  @io, FRAME_DATA, end_stream && is_last ? FLAG_END_STREAM : 0_u8, stream_id, chunk_len
                )
                to_write = chunk_len
                while to_write > 0
                  seg = segments[seg_idx]
                  take = Math.min(seg.size - seg_off, to_write)
                  @io.write(seg[seg_off, take]) if take > 0
                  seg_off += take
                  to_write -= take
                  if seg_off == seg.size
                    seg_idx += 1
                    seg_off = 0
                  end
                end
                @io.flush if is_last
              end
            end
            remaining -= chunk_len
            await_send_window(stream_id) if chunk_len == 0
          end
        end

        private def with_prepared_grpc_body(proto_bytes : Bytes, compression : String?, & : UInt8, Bytes ->) : Nil
          case compression
          when nil, "", "identity"
            yield 0_u8, proto_bytes
          when "gzip"
            Gzip.with_compressed(proto_bytes) { |comp| yield 1_u8, comp }
          when "zstd"
            Zstd.with_compressed(proto_bytes) { |comp| yield 1_u8, comp }
          else
            raise UnsupportedError.new("Unsupported gRPC compression encoding: #{compression.inspect}")
          end
        end

        private def prepare_grpc_body_pooled(proto_bytes : Bytes, compression : String?) : {UInt8, Bytes, NativeByteBuffer?}
          case compression
          when "gzip"
            buf = BufferPool.checkout(Math.max(1024, proto_bytes.size // 2 + 64))
            begin
              Gzip.compress_into(proto_bytes, buf)
              {1_u8, buf.to_slice, buf}
            rescue ex
              BufferPool.checkin(buf)
              raise ex
            end
          when "zstd"
            bound = ::Zstd.compress_bound(proto_bytes.size)
            buf = BufferPool.checkout(bound)
            begin
              Zstd.compress_into(proto_bytes, buf)
              {1_u8, buf.to_slice, buf}
            rescue ex
              BufferPool.checkin(buf)
              raise ex
            end
          when nil, "", "identity"
            {0_u8, proto_bytes, nil}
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
          total = H2Grpc.framed_size(body.size)

          segments = StaticArray[grpc_hdr.to_slice, body]
          write_segments(stream_id, segments.to_slice, total, end_stream)
        end

        private def write_headers_locked(stream_id : UInt32, header_block : Bytes, end_stream : Bool, max_sz : Int32) : Nil
          # Free the concurrency slot before the peer can observe END_STREAM and reuse it.
          @fc_mutex.synchronize { @open_streams.delete(stream_id) } if end_stream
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
            locked_write do
              @fc_mutex.synchronize { open_window_locked(stream_id) }
              H2Grpc.write_frame(@io, FRAME_DATA, flags, stream_id, Bytes.empty)
            end
            return
          end

          segments = StaticArray[data]
          write_segments(stream_id, segments.to_slice, data.size, end_stream)
        end

        # Must be called with `@write_mutex` held. Reserves all of `wanted` bytes, sent as frames
        # of at most `largest_frame` bytes, or nothing.
        private def try_reserve_send_window_exact(stream_id : UInt32, wanted : Int32 | Int64, largest_frame : Int32 = wanted.to_i32) : Bool
          @fc_mutex.synchronize do
            return false if largest_frame > @peer_max_frame_size
            return false if @closed.get || @reset_streams.includes?(stream_id)
            return false unless sw = @stream_windows[stream_id]?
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

        # Must be called with `@write_mutex` held. Reserves up to one frame (possibly 0 bytes).
        private def try_reserve_send_window(stream_id : UInt32, wanted : Int32) : Int32
          @fc_mutex.synchronize do
            sw = open_window_locked(stream_id)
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

        # Returns the send window of `stream_id`. Raises if nothing can be sent on it any more.
        private def open_window_locked(stream_id : UInt32) : Int64
          raise IO::Error.new("HTTP/2 connection closed") if @closed.get
          raise TimeoutError.new("Deadline exceeded") if @expired_streams.includes?(stream_id)
          if window = @stream_windows[stream_id]?
            return window
          end
          reason = @reset_streams.includes?(stream_id) ? "was reset by peer" : "is closed"
          raise Error.new("HTTP/2 stream #{stream_id} #{reason}")
        end

        # Blocks until `stream_id` has send window, or raises once it is reset, the connection
        # closes, or `write_timeout` elapses.
        private def await_send_window(stream_id : UInt32) : Nil
          deadline = @write_timeout.try { |t| Time.instant + t }
          expired = false

          loop do
            ch = Channel(Nil).new(1)
            ready = @fc_mutex.synchronize do
              available = Math.min(@conn_send_window, open_window_locked(stream_id)) > 0
              @waiters << ch unless available || expired
              available
            end
            return if ready
            raise IO::TimeoutError.new("Timed out waiting for HTTP/2 flow-control WINDOW_UPDATE") if expired

            if dl = deadline
              # On expiry, re-check the window once: it may have been replenished while this
              # fiber was waiting to be scheduled.
              select
              when ch.receive?
              when timeout(Math.max(dl - Time.instant, Time::Span.zero))
                remove_waiter(ch)
                expired = true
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

      # :nodoc:
      class GrpcMessageDecoder
        property? gzip : Bool
        property encoding : String?
        # Whether `#push_and_each_pooled_message` yields compressed messages as they are, for
        # `#decompress` later on.
        property? deferred = false
        getter max_message_bytes : Int32
        getter max_decompressed_bytes : Int32

        @buf : IO::Memory? = nil
        @read_pos = 0
        # Direct exact-sized assembly buffer for multi-frame messages (GC path)
        @asm_buf : Bytes? = nil
        @asm_filled : Int32 = 0
        @asm_compressed : UInt8 = 0_u8
        # Off-GC pooled assembly & pending buffers for zero-GC pooled decoding path
        @asm_native : NativeByteBuffer? = nil
        @asm_native_target : Int32 = 0
        @asm_native_compressed : UInt8 = 0_u8
        @pending_native : NativeByteBuffer? = nil
        @pending_read_pos : Int32 = 0

        def initialize(
          @gzip : Bool = false,
          @encoding : String? = nil,
          @max_message_bytes : Int32 = DEFAULT_MAX_MESSAGE_BYTES,
          @max_decompressed_bytes : Int32 = DEFAULT_MAX_DECOMPRESSED_BYTES,
        )
        end

        def close : Nil
          if b = @asm_native
            @asm_native = nil
            @asm_native_target = 0
            BufferPool.checkin(b)
          end
          if p = @pending_native
            @pending_native = nil
            @pending_read_pos = 0
            BufferPool.checkin(p)
          end
        end

        # Bytes buffered for a message that is not complete yet.
        def partial_bytes : Int32
          (@asm_native.try(&.size) || 0) + (@pending_native.try { |b| b.size - @pending_read_pos } || 0)
        end

        def push(chunk : Bytes) : Nil
          return if chunk.empty?
          io = @buf ||= IO::Memory.new
          io.seek(0, IO::Seek::End)
          io.write(chunk)
        end

        # Zero-GC-allocation message decoder yielding exclusively owned `PooledMessage`s
        # backed by `NativeByteBuffer`s from `BufferPool`. The yielded `PooledMessage`
        # NEVER aliases `chunk`, so callers can safely reuse a connection frame scratch
        # buffer and hand the `PooledMessage` across fibers/threads (calling `#release`
        # once consumed).
        def push_and_each_pooled_message(chunk : Bytes, & : PooledMessage ->) : Nil
          cur = chunk
          while !cur.empty?
            # 1. Fast continuation of an in-flight off-GC multi-frame assembly
            if abuf = @asm_native
              rem = @asm_native_target - abuf.size
              if cur.size <= rem
                abuf.write(cur)
                if abuf.size == @asm_native_target
                  cflag = @asm_native_compressed
                  @asm_native = nil
                  @asm_native_target = 0
                  yield finalize_pooled_assembly(abuf, cflag)
                end
                return
              else
                abuf.write(cur[0, rem])
                cflag = @asm_native_compressed
                @asm_native = nil
                @asm_native_target = 0
                yield finalize_pooled_assembly(abuf, cflag)
                cur = cur[rem..]
                next
              end
            end

            # 2. Fast path when no partial header/remainder is buffered
            pbuf = @pending_native
            if (pbuf.nil? || pbuf.size == @pending_read_pos) && cur.size >= 5
              compressed = cur[0]
              raw_len = IO::ByteFormat::BigEndian.decode(UInt32, cur[1, 4])
              if raw_len > @max_message_bytes.to_u32
                raise MessageTooLargeError.new(
                  "gRPC message length #{raw_len} exceeds max_message_bytes (#{@max_message_bytes})"
                )
              end
              msg_len = raw_len.to_i32

              if 5 + msg_len <= cur.size
                body_slice = cur[5, msg_len]
                msg = build_pooled_message(body_slice, compressed)
                yield msg
                if 5 + msg_len == cur.size
                  return
                end
                cur = cur[(5 + msg_len)..]
                next
              elsif compressed == 0_u8 || compressed == 1_u8
                # Multi-frame message: checkout exact-sized off-GC buffer once and fill directly
                target_buf = BufferPool.checkout(msg_len)
                avail_body = cur.size - 5
                target_buf.write(cur[5, avail_body]) if avail_body > 0
                @asm_native = target_buf
                @asm_native_target = msg_len
                @asm_native_compressed = compressed
                return
              else
                raise Error.new("Invalid gRPC compression flag: #{compressed}")
              end
            end

            # 3. General path: accumulate fragmented header (< 5 bytes) into off-GC pending buffer
            pend = @pending_native ||= BufferPool.checkout(1024)
            pend.write(cur)
            drain_pending_pooled { |m| yield m }
            return
          end
        end

        private def build_pooled_message(body_slice : Bytes, compressed : UInt8) : PooledMessage
          return PooledMessage.empty if body_slice.empty? && compressed <= 1_u8
          if compressed == 0_u8
            PooledMessage.copy(body_slice)
          elsif compressed == 1_u8
            deferred? ? PooledMessage.copy(body_slice, message_encoding) : decompress_into_pooled_message(body_slice, message_encoding)
          else
            raise Error.new("Invalid gRPC compression flag: #{compressed}")
          end
        end

        private def finalize_pooled_assembly(abuf : NativeByteBuffer, compressed : UInt8) : PooledMessage
          if compressed == 0_u8
            if abuf.empty?
              BufferPool.checkin(abuf)
              return PooledMessage.empty
            end
            PooledMessage.take(abuf)
          elsif compressed == 1_u8
            keep = false
            begin
              encoding = message_encoding
              if deferred?
                keep = true
                PooledMessage.take(abuf, encoding)
              else
                decompress_into_pooled_message(abuf.to_slice, encoding)
              end
            ensure
              BufferPool.checkin(abuf) unless keep
            end
          else
            BufferPool.checkin(abuf)
            raise Error.new("Invalid gRPC compression flag: #{compressed}")
          end
        end

        private def message_encoding : String
          case @encoding || (@gzip ? "gzip" : nil)
          when "gzip" then "gzip"
          when "zstd" then "zstd"
          else             raise UnsupportedError.new("Compressed gRPC message received without gzip or zstd encoding enabled")
          end
        end

        # Returns the contents of a message received while `#deferred?`, which it releases. Any
        # fiber may call this.
        def decompress(message : PooledMessage) : PooledMessage
          return message unless encoding = message.encoding
          begin
            decompress_into_pooled_message(message.bytes, encoding)
          ensure
            message.release
          end
        end

        private def decompress_into_pooled_message(payload : Bytes, encoding : String) : PooledMessage
          out_buf = BufferPool.checkout
          begin
            if encoding == "gzip"
              Gzip.decompress_into(payload, out_buf, @max_decompressed_bytes)
            else
              Zstd.decompress_into(payload, out_buf, @max_decompressed_bytes)
            end
          rescue ex
            BufferPool.checkin(out_buf)
            raise ex
          end
          PooledMessage.take(out_buf)
        end

        private def drain_pending_pooled(& : PooledMessage ->) : Nil
          pend = @pending_native
          return unless pend
          loop do
            available = pend.size - @pending_read_pos
            break if available < 5
            raw = pend.to_slice
            compressed = raw[@pending_read_pos]
            raw_len = IO::ByteFormat::BigEndian.decode(UInt32, raw[@pending_read_pos + 1, 4])
            if raw_len > @max_message_bytes.to_u32
              raise MessageTooLargeError.new(
                "gRPC message length #{raw_len} exceeds max_message_bytes (#{@max_message_bytes})"
              )
            end
            msg_len = raw_len.to_i32
            if available < 5 + msg_len
              # Transition to direct exact-sized assembly if payload is larger than remaining
              if (compressed == 0_u8 || compressed == 1_u8) && msg_len > 0
                target_buf = BufferPool.checkout(msg_len)
                avail_body = available - 5
                target_buf.write(raw[@pending_read_pos + 5, avail_body]) if avail_body > 0
                pend.clear
                @pending_read_pos = 0
                @asm_native = target_buf
                @asm_native_target = msg_len
                @asm_native_compressed = compressed
              end
              return
            end

            body_slice = raw[@pending_read_pos + 5, msg_len]
            @pending_read_pos += 5 + msg_len
            msg = build_pooled_message(body_slice, compressed)
            yield msg
          end

          if @pending_read_pos > 0 && @pending_read_pos == pend.size
            pend.clear
            @pending_read_pos = 0
          end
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

            io_buf = @buf
            if (io_buf.nil? || io_buf.size == 0) && @read_pos == 0 && cur.size >= 5
              compressed = cur[0]
              raw_len = IO::ByteFormat::BigEndian.decode(UInt32, cur[1, 4])
              if raw_len > @max_message_bytes.to_u32
                raise MessageTooLargeError.new(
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
          io_buf = @buf
          return unless io_buf
          loop do
            available = io_buf.size - @read_pos
            break if available < 5

            raw = io_buf.to_slice
            compressed = raw[@read_pos]
            raw_len = IO::ByteFormat::BigEndian.decode(UInt32, raw[@read_pos + 1, 4])
            if raw_len > @max_message_bytes.to_u32
              raise MessageTooLargeError.new(
                "gRPC message length #{raw_len} exceeds max_message_bytes (#{@max_message_bytes})"
              )
            end
            msg_len = raw_len.to_i32
            break if available < 5 + msg_len

            if compressed == 0_u8 && @read_pos == 0 && 5 + msg_len == io_buf.size
              # Transfer ownership of the exact-sized accumulated buffer with zero copy!
              payload = raw[5, msg_len]
              @buf = nil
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
          if @read_pos > 0 && @read_pos == io_buf.size
            io_buf.clear
            @read_pos = 0
          end
        end
      end
    end
  end
end
