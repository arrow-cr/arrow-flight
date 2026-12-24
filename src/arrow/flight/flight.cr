require "openssl"
require "sync"
require "arrow-array"
require "arrow-ipc"
require "./protobuf"
require "./h2_grpc"

# Apache Arrow columnar data platform for Crystal.
module Arrow
  # Pure-Crystal Apache Arrow Flight RPC server, multiplexed HTTP/2 gRPC client,
  # connection pool, and `Flight.proto` wire codec.
  #
  # ```
  # require "arrow-flight"
  #
  # client = Arrow::Flight::FlightClient.connect("127.0.0.1", 8815)
  # begin
  #   info = client.get_flight_info(Arrow::Flight::FlightDescriptor.for_path(["sales"]))
  #   stream = client.do_get(info.endpoints[0].ticket)
  #   begin
  #     stream.each_batch { |batch| batch.release }
  #   ensure
  #     stream.close
  #   end
  # ensure
  #   client.close
  # end
  # ```
  module Flight
    # Official Apache Arrow Flight gRPC method path for `Handshake`.
    PATH_HANDSHAKE = "/arrow.flight.protocol.FlightService/Handshake"
    # Official Apache Arrow Flight gRPC method path for `GetFlightInfo`.
    PATH_GET_FLIGHT_INFO = "/arrow.flight.protocol.FlightService/GetFlightInfo"
    # Official Apache Arrow Flight gRPC method path for `GetSchema`.
    PATH_GET_SCHEMA = "/arrow.flight.protocol.FlightService/GetSchema"
    # Official Apache Arrow Flight gRPC method path for `ListFlights`.
    PATH_LIST_FLIGHTS = "/arrow.flight.protocol.FlightService/ListFlights"
    # Official Apache Arrow Flight gRPC method path for `DoGet`.
    PATH_DO_GET = "/arrow.flight.protocol.FlightService/DoGet"
    # Official Apache Arrow Flight gRPC method path for `DoPut`.
    PATH_DO_PUT = "/arrow.flight.protocol.FlightService/DoPut"
    # Official Apache Arrow Flight gRPC method path for `DoAction`.
    PATH_DO_ACTION = "/arrow.flight.protocol.FlightService/DoAction"

    # Authenticated caller context returned by `FlightServer`'s `auth_context_handler`.
    #
    # ```
    # if auth = Arrow::Flight::AuthContext.current
    #   puts "Caller: #{auth.principal} (roles=#{auth.roles})"
    # end
    # ```
    struct AuthContext
      # Authenticated principal identifier (username, subject, or API key ID).
      getter principal : String
      # Optional tenant identifier associated with the caller.
      getter tenant_id : String?
      # Role names granted to the caller.
      getter roles : Array(String)
      # Arbitrary string metadata attached by the auth handler.
      getter metadata : Hash(String, String)

      # Creates an `AuthContext` for `principal` with optional `tenant_id`, `roles`, and `metadata`.
      def initialize(
        @principal : String,
        @tenant_id : String? = nil,
        @roles : Array(String) = [] of String,
        @metadata : Hash(String, String) = {} of String => String,
      )
      end

      # Returns the `AuthContext` bound to the current RPC fiber, or `nil` if unauthenticated.
      def self.current : AuthContext?
        RequestContext.current.try(&.auth)
      end
    end

    # Per-RPC fiber-local request context carrying HTTP/2 headers, optional
    # `AuthContext`, and a cooperative `CancellationToken` tied to `RST_STREAM`.
    #
    # ```
    # if ctx = Arrow::Flight::RequestContext.current
    #   ctx.cancellation.check!
    #   puts ctx.tenant_id
    # end
    # ```
    class RequestContext
      # Lowercase HTTP/2 request headers received for this RPC.
      getter headers : Hash(String, String)
      # Authenticated caller context, if an auth handler populated one.
      getter auth : AuthContext?
      # Cooperative cancellation token triggered when the client resets the stream.
      getter cancellation : CancellationToken

      @@mutex = Sync::RWLock.new
      @@by_fiber = {} of UInt64 => RequestContext

      # Creates a `RequestContext` with request `headers`, optional `auth`, and `cancellation` token.
      def initialize(
        @headers : Hash(String, String) = {} of String => String,
        @auth : AuthContext? = nil,
        @cancellation : CancellationToken = CancellationToken.new,
      )
      end

      # Returns the tenant ID from `#auth`, falling back to the `x-tenant-id` header.
      def tenant_id : String?
        @auth.try(&.tenant_id) || @headers["x-tenant-id"]?
      end

      # Returns the `RequestContext` bound to the current fiber, or `nil` outside an RPC.
      def self.current : RequestContext?
        fid = Fiber.current.object_id
        @@mutex.read { @@by_fiber[fid]? }
      end

      # Binds `ctx` as the current fiber's `RequestContext` for the duration of the block.
      def self.with_current(ctx : RequestContext, &)
        fid = Fiber.current.object_id
        prev = @@mutex.write do
          old = @@by_fiber[fid]?
          @@by_fiber[fid] = ctx
          old
        end
        begin
          yield
        ensure
          @@mutex.write do
            if prev
              @@by_fiber[fid] = prev
            else
              @@by_fiber.delete(fid)
            end
          end
        end
      end
    end

    # Helper converting Arrow schemas and batches to/from official Apache
    # Arrow Flight IPC v5 Flatbuffers wire payloads.
    module WireCodec
      extend self

      # Encodes `schema` as an encapsulated Apache Arrow IPC v5 Schema message:
      # `[0xFF, 0xFF, 0xFF, 0xFF]` + `uint32_le(padded_len)` + 8-byte-aligned
      # Flatbuffer `Message(Schema)`.
      #
      # Used for `FlightInfo.schema`, `ActionCreatePreparedStatementResult`
      # (`dataset_schema` / `parameter_schema`), and `CommandGetTables`
      # `table_schema` column values.
      def encode_schema(schema : Arrow::Schema) : Bytes
        Arrow::IPC.encode_schema_message(schema)
      end

      # Encodes `schema` as a raw Flatbuffer `Message(Schema)` (without
      # continuation marker or length prefix) for `FlightData.data_header`.
      def encode_flight_schema_header(schema : Arrow::Schema) : Bytes
        Arrow::IPC.encode_schema_flatbuffer(schema)
      end

      # Decodes a schema from any supported Arrow IPC wire format:
      # - Standard Arrow IPC v5 encapsulated Schema (`0xFFFFFFFF` + len + FB)
      # - Legacy Arrow IPC v4 encapsulated Schema (`len` + FB)
      # - Raw Flatbuffer `Message(Schema)` (`FlightData.data_header`)
      def decode_schema(bytes : Bytes) : Arrow::Schema
        Arrow::IPC.decode_schema_message(bytes)
      end

      # Encodes `batch` into `{data_header, data_body}` for a standard Apache
      # Arrow Flight `FlightData` message:
      # - `data_header`: raw Flatbuffer `Message(RecordBatch)` (`bodyLength == data_body.size`)
      # - `data_body`: concatenated 8-byte-aligned Arrow IPC buffers
      def encode_flight_batch(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : {Bytes, Bytes}
        Arrow::IPC.encode_record_batch_parts(batch, pool)
      end

      # Decodes a `RecordBatch` from `FlightData.{data_header, data_body}`.
      def decode_flight_batch(
        header : Bytes,
        body : Bytes,
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch
        if header.empty?
          raise Error.new("Empty FlightData RecordBatch header")
        end
        Arrow::IPC.decode_record_batch_parts(header, body, schema, pool)
      end

      # Encodes `batch` into `{data_header, data_body}` directly inside `buf`
      # (off-GC `NativeByteBuffer`) via `Arrow::IPC::WireCodec.write_record_batch`,
      # eliminating per-batch GC `Bytes.new` body allocations.
      # The returned slices alias `buf` and remain valid only while `buf` is owned.
      def encode_flight_batch_into(
        buf : H2Grpc::NativeByteBuffer,
        batch : Arrow::RecordBatch,
        pool : Arrow::MemoryPool,
      ) : {Bytes, Bytes}
        buf.clear
        meta_total, body_len = Arrow::IPC::WireCodec.write_record_batch(buf, batch, pool)
        raw = buf.to_slice
        header = meta_total > 8 ? raw[8, meta_total - 8] : Bytes.empty
        body = body_len > 0_i64 ? raw[meta_total, body_len.to_i32] : Bytes.empty
        {header, body}
      end

      # Encodes `batch` into a pooled off-GC buffer, yields `{data_header, data_body}`,
      # and returns the buffer to `H2Grpc::BufferPool` in `ensure`.
      def with_encoded_flight_batch(
        batch : Arrow::RecordBatch,
        pool : Arrow::MemoryPool,
        & : Bytes, Bytes -> T
      ) : T forall T
        H2Grpc::BufferPool.with_buffer do |buf|
          header, body = encode_flight_batch_into(buf, batch, pool)
          yield header, body
        end
      end

      # Zero-copy Protobuf scanner for `FlightData` returning `{data_header, data_body}`
      # slices directly aliasing `bytes` (zero `IO::Memory` / `Bytes.new` allocations).
      def parse_flight_data_slices(bytes : Bytes) : {Bytes, Bytes}
        hdr = Bytes.empty
        body = Bytes.empty
        ptr = bytes.to_unsafe
        len = bytes.size
        pos = 0

        while pos < len
          # Read varint tag
          tag = 0_u64
          shift = 0
          loop do
            raise Error.new("Unexpected EOF in FlightData protobuf tag") if pos >= len
            b = ptr[pos]
            pos += 1
            tag |= (b.to_u64 & 0x7F_u64) << shift
            break if (b & 0x80_u8) == 0_u8
            shift += 7
            raise Error.new("FlightData protobuf tag varint overflow") if shift >= 64
          end

          fn = (tag >> 3).to_i32
          wt = (tag & 0x07_u64).to_i32

          case wt
          when 2 # WIRE_LEN
            flen = 0_u64
            fshift = 0
            loop do
              raise Error.new("Unexpected EOF in FlightData protobuf length") if pos >= len
              b = ptr[pos]
              pos += 1
              flen |= (b.to_u64 & 0x7F_u64) << fshift
              break if (b & 0x80_u8) == 0_u8
              fshift += 7
              raise Error.new("FlightData protobuf length varint overflow") if fshift >= 64
            end
            n = flen.to_i32
            raise Error.new("Unexpected EOF in FlightData protobuf payload") if n < 0 || pos + n > len
            if fn == 2
              hdr = n > 0 ? Bytes.new(ptr + pos, n) : Bytes.empty
            elsif fn == 1000
              body = n > 0 ? Bytes.new(ptr + pos, n) : Bytes.empty
            end
            pos += n
          when 0 # WIRE_VARINT
            loop do
              raise Error.new("Unexpected EOF in FlightData protobuf varint") if pos >= len
              b = ptr[pos]
              pos += 1
              break if (b & 0x80_u8) == 0_u8
            end
          when 1 # WIRE_FIXED64
            raise Error.new("Unexpected EOF skipping fixed64") if pos + 8 > len
            pos += 8
          when 5 # WIRE_FIXED32
            raise Error.new("Unexpected EOF skipping fixed32") if pos + 4 > len
            pos += 4
          else
            raise Error.new("Unknown FlightData protobuf wire type: #{wt}")
          end
        end

        {hdr, body}
      end
    end

    # Optional mixin for `Arrow::BatchStream`s that carry a pre-encoded Arrow IPC
    # raw Flatbuffer `Message(Schema)` header (`FlightData.data_header`) so
    # repeated prepared statement executions avoid re-encoding the schema.
    module CachedFlightSchemaStream
      # Returns a pre-encoded raw Flatbuffer `Message(Schema)` byte slice for
      # `FlightData.data_header`, or `nil` to encode dynamically.
      abstract def cached_flight_schema_header : Bytes?

      # Returns `true` when this stream is bounded and safe to drain inline.
      def bounded_flight_stream? : Bool
        false
      end
    end

    # Optional mixin for `FlightService`s that can indicate when a `DoGet` ticket
    # targets a fast, bounded, in-memory prepared query safe to execute inline
    # when no other RPCs are active on the connection.
    module FastInlineDoGetService
      # Returns `true` if `ticket_proto` can be executed inline without spawning a worker fiber.
      abstract def fast_inline_bounded_ticket?(ticket_proto : Bytes) : Bool
    end

    # Extensible Arrow Flight service handler contract.
    #
    # Include this module in a service class and pass an instance to `FlightServer.new`.
    module FlightService
      # Returns `FlightInfo` (schema and endpoints) describing how to fetch `descriptor`.
      abstract def get_flight_info(descriptor : FlightDescriptor) : FlightInfo

      # Lists available flights matching `criteria`.
      abstract def list_flights(criteria : Criteria) : Array(FlightInfo)

      # Streams record batches for `ticket` back to the client.
      abstract def do_get(ticket : Ticket) : Arrow::BatchStream

      # Receives a client-uploaded stream of record batches for `descriptor`.
      # Implementations take ownership of `batches` and must release them.
      abstract def do_put(
        descriptor : FlightDescriptor,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
      ) : PutResult

      # Executes a custom server action and returns zero or more `ActionResult` payloads.
      abstract def do_action(action : Action) : Array(ActionResult)

      # Returns the serialized Arrow IPC schema for `descriptor` (defaults to `get_flight_info`).
      def get_schema(descriptor : FlightDescriptor) : SchemaResult
        SchemaResult.new(get_flight_info(descriptor).schema_bytes)
      end
    end

    # Multi-fiber concurrent HTTP/2 (h2c & h2/TLS/mTLS) gRPC Arrow Flight server
    # with RFC 7540 connection & per-stream flow control, SETTINGS enforcement,
    # zstd/gzip compression, bounded message sizes, timeouts, and auth interceptors.
    #
    # ```
    # server = Arrow::Flight::FlightServer.new(my_service, host: "127.0.0.1", port: 8815)
    # server.start
    # puts "Listening on #{server.uri}"
    # ```
    class FlightServer
      # `FlightService` handler serving incoming RPCs.
      getter service : FlightService
      # Memory pool used when decoding incoming Arrow batches.
      getter pool : Arrow::MemoryPool
      # Bind host address (e.g. `"127.0.0.1"` or `"0.0.0.0"`).
      getter host : String
      # Bound TCP listen port (resolved from ephemeral port `0` after binding).
      getter port : Int32
      # Optional server TLS/mTLS context for `h2` over TLS.
      getter tls_context : OpenSSL::SSL::Context::Server?
      # Maximum concurrent HTTP/2 streams advertised per connection.
      getter max_concurrent_streams : UInt32
      # Maximum HTTP/2 frame payload size in bytes.
      getter max_frame_size : UInt32
      # Initial HTTP/2 per-stream flow-control window size in bytes.
      getter initial_window : UInt32
      # Maximum permitted compressed gRPC message size in bytes.
      getter max_message_bytes : Int32
      # Maximum permitted decompressed gRPC message size in bytes.
      getter max_decompressed_bytes : Int32
      # Optional socket read timeout per connection.
      getter read_timeout : Time::Span?
      # Optional socket write timeout per connection.
      getter write_timeout : Time::Span?
      # Optional idle connection timeout before closing an inactive client.
      getter idle_timeout : Time::Span?
      # Optional response compression algorithm (`"gzip"`, `"zstd"`, or `nil`).
      getter compression : String?

      @server : TCPServer
      @running = Atomic(Bool).new(false)
      @exec_ctx : Fiber::ExecutionContext
      @auth_handler : Proc(Hash(String, String), Bool)?
      @auth_context_handler : Proc(Hash(String, String), AuthContext?)?
      @sockets_mutex = Sync::Mutex.new
      @active_sockets = Set(TCPSocket).new
      @total_connections = Atomic(Int64).new(0_i64)

      # Returns the cumulative number of TCP connections accepted by this server.
      def total_connections : Int64
        @total_connections.get
      end

      # Binds a new `FlightServer` on `host:port` dispatching to `service`.
      # Call `#start` to begin accepting HTTP/2 gRPC connections.
      def initialize(
        @service : FlightService,
        @host : String = "127.0.0.1",
        port : Int32 = 0,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @exec_ctx : Fiber::ExecutionContext = Fiber::ExecutionContext.default,
        @tls_context : OpenSSL::SSL::Context::Server? = nil,
        @auth_handler : Proc(Hash(String, String), Bool)? = nil,
        @auth_context_handler : Proc(Hash(String, String), AuthContext?)? = nil,
        @max_concurrent_streams : UInt32 = H2Grpc::DEFAULT_MAX_CONCURRENT_STREAMS,
        @max_frame_size : UInt32 = H2Grpc::DEFAULT_MAX_FRAME_SIZE,
        @initial_window : UInt32 = H2Grpc::DEFAULT_LOCAL_WINDOW,
        @max_message_bytes : Int32 = H2Grpc::DEFAULT_MAX_MESSAGE_BYTES,
        @max_decompressed_bytes : Int32 = H2Grpc::DEFAULT_MAX_DECOMPRESSED_BYTES,
        @read_timeout : Time::Span? = nil,
        @write_timeout : Time::Span? = nil,
        @idle_timeout : Time::Span? = nil,
        @compression : String? = nil,
      )
        @max_frame_size = @max_frame_size.clamp(H2Grpc::MIN_MAX_FRAME_SIZE, H2Grpc::MAX_MAX_FRAME_SIZE)
        if ctx = @tls_context
          ctx.alpn_protocol = "h2"
        end
        @server = TCPServer.new(@host, port)
        @port = @server.local_address.port
      end

      # Returns the server's `grpc://` or `grpc+tls://` URI.
      def uri : String
        scheme = @tls_context ? "grpc+tls" : "grpc"
        "#{scheme}://#{@host}:#{@port}"
      end

      # Starts accepting client connections in a background fiber.
      def start : Nil
        return if @running.swap(true)
        @exec_ctx.spawn do
          while @running.get
            begin
              client = @server.accept?
              break unless client
              spawn_connection(client)
            rescue IO::Error
              break
            end
          end
        end
      end

      private def spawn_connection(socket : TCPSocket) : Nil
        @exec_ctx.spawn { handle_connection(socket) }
      end

      # Stops accepting new connections and closes all active client sockets.
      def stop : Nil
        return unless @running.swap(false)
        @server.close rescue nil
        sockets = @sockets_mutex.synchronize do
          list = @active_sockets.to_a
          @active_sockets.clear
          list
        end
        sockets.each { |s| s.close rescue nil }
      end

      # :nodoc:
      DEFAULT_RESP_HEADERS_BYTES = H2Grpc::Hpack.encode_headers([
        {":status", "200"},
        {"content-type", "application/grpc"},
        {"grpc-accept-encoding", "identity, gzip, zstd"},
      ])
      # :nodoc:
      ERROR_RESP_HEADERS_BYTES = H2Grpc::Hpack.encode_headers([
        {":status", "200"},
        {"content-type", "application/grpc"},
      ])
      # :nodoc:
      OK_TRAILERS_BYTES = H2Grpc::Hpack.encode_headers([
        {"grpc-status", "0"},
      ])

      private class InboundStreamState
        getter path : String
        getter headers : Hash(String, String)
        getter decoder : H2Grpc::GrpcMessageDecoder
        getter messages : Array(H2Grpc::PooledMessage)
        property unacked_rx : UInt32 = 0_u32

        def initialize(
          @path : String,
          @headers : Hash(String, String),
          @decoder : H2Grpc::GrpcMessageDecoder,
        )
          @messages = [] of H2Grpc::PooledMessage
        end

        def release : Nil
          @decoder.close
          @messages.each(&.release)
          @messages.clear
        end
      end

      private def handle_connection(raw_socket : TCPSocket) : Nil
        @total_connections.add(1_i64)
        @sockets_mutex.synchronize { @active_sockets.add(raw_socket) }
        raw_socket.tcp_nodelay = true
        raw_socket.sync = false
        raw_socket.buffer_size = 262_144
        raw_socket.write_timeout = @write_timeout if @write_timeout
        raw_socket.read_timeout = @read_timeout if @read_timeout

        io : IO = raw_socket
        ssl_socket : OpenSSL::SSL::Socket::Server? = nil
        writer : H2Grpc::ConnectionWriter? = nil
        active_mutex = Sync::Mutex.new
        active_cancels = {} of UInt32 => CancellationToken
        inbound_streams = {} of UInt32 => InboundStreamState
        frame_scratch : H2Grpc::NativeByteBuffer? = nil
        pending_hdr_buf : H2Grpc::NativeByteBuffer? = nil

        begin
          if tls_ctx = @tls_context
            ssl_socket = OpenSSL::SSL::Socket::Server.new(raw_socket, tls_ctx)
            ssl_socket.sync = false
            ssl_socket.buffer_size = 65_536
            io = ssl_socket
          end

          # Read and validate HTTP/2 client connection preface (stack-allocated)
          preface = uninitialized UInt8[24]
          io.read_fully(preface.to_slice)
          return unless preface.to_slice == H2Grpc::PREFACE

          conn_writer = H2Grpc::ConnectionWriter.new(io, write_timeout: @write_timeout)
          writer = conn_writer

          # Send server SETTINGS + initial connection-level WINDOW_UPDATE on stream 0
          conn_writer.write_server_preface(
            initial_window: @initial_window,
            max_concurrent_streams: @max_concurrent_streams,
            max_frame_size: @max_frame_size
          )

          hpack_decoder = H2Grpc::Hpack::Decoder.new
          last_stream_id = 0_u32
          conn_unacked_rx = 0_u32
          rx_window_threshold = Math.max(1_u32, @initial_window // 2_u32)

          pending_hdr_stream : UInt32? = nil
          pending_hdr_end_stream = false
          frame_buf = H2Grpc::BufferPool.checkout(65_536)
          frame_scratch = frame_buf
          hdr_buf = H2Grpc::BufferPool.checkout(1024)
          pending_hdr_buf = hdr_buf

          loop do
            active_count = active_mutex.synchronize { active_cancels.size } + inbound_streams.size
            if active_count == 0 && (idle = @idle_timeout)
              raw_socket.read_timeout = idle
            else
              raw_socket.read_timeout = @read_timeout
            end

            frame = begin
              H2Grpc.read_frame_into(io, frame_buf, max_frame_size: @max_frame_size.to_i32)
            rescue ex : IO::TimeoutError
              still_idle = active_mutex.synchronize { active_cancels.empty? } && inbound_streams.empty?
              if still_idle && @idle_timeout
                conn_writer.write_goaway(last_stream_id, H2Grpc::ERR_NO_ERROR) rescue nil
                break
              elsif @read_timeout.nil?
                next
              else
                raise ex
              end
            rescue ex : H2Grpc::FrameSizeError
              conn_writer.write_goaway(last_stream_id, H2Grpc::ERR_FRAME_SIZE_ERROR) rescue nil
              break
            end

            break unless frame

            case frame.type
            when H2Grpc::FRAME_SETTINGS
              unless frame.ack?
                entries = H2Grpc.parse_settings(frame.payload)
                conn_writer.on_peer_settings(entries)
                entries.each do |id, val|
                  if id == H2Grpc::SETTINGS_HEADER_TABLE_SIZE
                    hpack_decoder.update_max_table_size(val.to_i32)
                  end
                end
                conn_writer.write_settings_ack
              end
            when H2Grpc::FRAME_PING
              conn_writer.write_ping_ack(frame.payload) unless frame.ack?
            when H2Grpc::FRAME_GOAWAY
              break
            when H2Grpc::FRAME_WINDOW_UPDATE
              inc = H2Grpc.parse_window_update(frame.payload)
              conn_writer.on_window_update(frame.stream_id, inc)
            when H2Grpc::FRAME_PRIORITY
              # Stream priority hints ignored
            when H2Grpc::FRAME_RST_STREAM
              if st = inbound_streams.delete(frame.stream_id)
                st.release
              end
              conn_writer.on_stream_reset(frame.stream_id)
              if tok = active_mutex.synchronize { active_cancels[frame.stream_id]? }
                tok.cancel("Client sent RST_STREAM")
              end
              if pending_hdr_stream == frame.stream_id
                pending_hdr_stream = nil
                pending_hdr_end_stream = false
                hdr_buf.clear
              end
            when H2Grpc::FRAME_HEADERS
              last_stream_id = frame.stream_id if frame.stream_id > last_stream_id
              frag = H2Grpc.strip_headers_payload(frame)
              if frame.end_headers?
                headers = hpack_decoder.decode(frag)
                handle_decoded_headers(
                  conn_writer,
                  frame.stream_id,
                  headers,
                  frame.end_stream?,
                  inbound_streams,
                  active_mutex,
                  active_cancels
                )
              else
                pending_hdr_stream = frame.stream_id
                pending_hdr_end_stream = frame.end_stream?
                hdr_buf.clear
                hdr_buf.write(frag)
              end
            when H2Grpc::FRAME_CONTINUATION
              next unless pending_hdr_stream == frame.stream_id
              hdr_buf.write(frame.payload)
              if frame.end_headers?
                headers = hpack_decoder.decode(hdr_buf.to_slice)
                end_stream = pending_hdr_end_stream
                pending_hdr_stream = nil
                pending_hdr_end_stream = false
                hdr_buf.clear
                handle_decoded_headers(
                  conn_writer,
                  frame.stream_id,
                  headers,
                  end_stream,
                  inbound_streams,
                  active_mutex,
                  active_cancels
                )
              end
            when H2Grpc::FRAME_DATA
              raw_len = frame.payload.size.to_u32
              if raw_len > 0_u32
                conn_unacked_rx &+= raw_len
                if conn_unacked_rx >= rx_window_threshold
                  conn_writer.write_window_update(0_u32, conn_unacked_rx)
                  conn_unacked_rx = 0_u32
                end
              end
              if st = inbound_streams[frame.stream_id]?
                if raw_len > 0_u32 && !frame.end_stream?
                  st.unacked_rx &+= raw_len
                  if st.unacked_rx >= rx_window_threshold
                    conn_writer.write_window_update(frame.stream_id, st.unacked_rx)
                    st.unacked_rx = 0_u32
                  end
                end
                begin
                  data = H2Grpc.strip_data_payload(frame)
                  st.decoder.push_and_each_pooled_message(data) { |m| st.messages << m }
                rescue ex
                  if failed_st = inbound_streams.delete(frame.stream_id)
                    failed_st.release
                  end
                  spawn_error_response(conn_writer, frame.stream_id, "13", ex.message || ex.class.name)
                  next
                end
              end
              if frame.end_stream?
                if st = inbound_streams.delete(frame.stream_id)
                  st.decoder.close
                  spawn_rpc(conn_writer, frame.stream_id, st.path, st.headers, st.messages, active_mutex, active_cancels)
                end
              end
            end
          end
        rescue IO::Error | OpenSSL::SSL::Error | H2Grpc::FlowControlError | H2Grpc::ProtocolError
          # Client disconnected or protocol error
        ensure
          inbound_streams.each_value(&.release)
          inbound_streams.clear
          H2Grpc::BufferPool.checkin(frame_scratch) if frame_scratch
          H2Grpc::BufferPool.checkin(pending_hdr_buf) if pending_hdr_buf
          writer.try(&.close)
          active_mutex.synchronize do
            active_cancels.each_value { |tok| tok.cancel("Connection closed") }
            active_cancels.clear
          end
          ssl_socket.try { |s| s.close rescue nil }
          raw_socket.close rescue nil
          @sockets_mutex.synchronize { @active_sockets.delete(raw_socket) }
        end
      end

      private def handle_decoded_headers(
        writer : H2Grpc::ConnectionWriter,
        stream_id : UInt32,
        headers : Hash(String, String),
        end_stream : Bool,
        inbound_streams : Hash(UInt32, InboundStreamState),
        active_mutex : Sync::Mutex,
        active_cancels : Hash(UInt32, CancellationToken),
      ) : Nil
        if path = headers[":path"]?
          in_flight = active_mutex.synchronize { active_cancels.size } + inbound_streams.size
          if in_flight.to_u32 >= @max_concurrent_streams
            writer.write_rst_stream(stream_id, H2Grpc::ERR_REFUSED_STREAM)
            return
          end

          enc = headers["grpc-encoding"]?
          dec = H2Grpc::GrpcMessageDecoder.new(
            gzip: enc == "gzip",
            encoding: enc,
            max_message_bytes: @max_message_bytes,
            max_decompressed_bytes: @max_decompressed_bytes,
          )
          inbound_streams[stream_id] = InboundStreamState.new(path, headers, dec)
          writer.register_stream(stream_id)
        end

        if end_stream
          if st = inbound_streams.delete(stream_id)
            st.decoder.close
            spawn_rpc(writer, stream_id, st.path, st.headers, st.messages, active_mutex, active_cancels)
          end
        end
      end

      private def spawn_error_response(
        writer : H2Grpc::ConnectionWriter,
        stream_id : UInt32,
        status : String,
        message : String,
      ) : Nil
        @exec_ctx.spawn do
          begin
            writer.write_headers(stream_id, ERROR_RESP_HEADERS_BYTES, end_stream: false)
            send_trailers(writer, stream_id, status, message)
          rescue IO::Error | Error
          ensure
            writer.finish_stream(stream_id)
          end
        end
      end

      private def spawn_rpc(
        writer : H2Grpc::ConnectionWriter,
        stream_id : UInt32,
        path : String,
        headers : Hash(String, String),
        req_messages : Array(H2Grpc::PooledMessage),
        active_mutex : Sync::Mutex,
        active_cancels : Hash(UInt32, CancellationToken),
      ) : Nil
        # Fast inline execution for non-blocking unary GetFlightInfo or fast bounded
        # prepared DoGet when peer flow-control window is large and no competing RPCs
        # are active, eliminating per-RPC fiber spawn + cross-thread scheduling overhead.
        inline_ok = if (path == PATH_GET_FLIGHT_INFO || path == PATH_GET_SCHEMA) && writer.peer_initial_window >= 4096
                      true
                    elsif path == PATH_DO_GET && writer.peer_initial_window >= 65_535 &&
                          !req_messages.empty? &&
                          (svc = @service).is_a?(FastInlineDoGetService) &&
                          active_mutex.synchronize { active_cancels.empty? }
                      svc.fast_inline_bounded_ticket?(req_messages[0].bytes)
                    else
                      false
                    end

        if inline_ok
          cancel = CancellationToken.new
          begin
            dispatch_rpc(writer, stream_id, path, headers, req_messages, cancel)
          rescue IO::Error | OpenSSL::SSL::Error
            # Connection closed mid-RPC
          ensure
            req_messages.each(&.release)
            writer.finish_stream(stream_id)
          end
          return
        end

        cancel = CancellationToken.new
        active_mutex.synchronize { active_cancels[stream_id] = cancel }

        @exec_ctx.spawn do
          begin
            dispatch_rpc(writer, stream_id, path, headers, req_messages, cancel)
          rescue IO::Error | OpenSSL::SSL::Error
            # Connection closed mid-RPC
          ensure
            req_messages.each(&.release)
            active_mutex.synchronize { active_cancels.delete(stream_id) }
            writer.finish_stream(stream_id)
          end
        end
      end

      private def negotiate_compression(headers : Hash(String, String)) : String?
        pref = @compression
        return nil unless pref
        accept = headers["grpc-accept-encoding"]?
        return pref if accept.nil?
        accepted = accept.split(',').map(&.strip)
        accepted.includes?(pref) ? pref : nil
      end

      private def authenticate(headers : Hash(String, String)) : {Bool, AuthContext?}
        if ctx_handler = @auth_context_handler
          auth_ctx = ctx_handler.call(headers)
          return {false, nil} unless auth_ctx
          if handler = @auth_handler
            return {false, nil} unless handler.call(headers)
          end
          return {true, auth_ctx}
        end

        if handler = @auth_handler
          return {handler.call(headers), nil}
        end

        {true, nil}
      end

      private def dispatch_rpc(
        writer : H2Grpc::ConnectionWriter,
        stream_id : UInt32,
        path : String,
        headers : Hash(String, String),
        req_messages : Array(H2Grpc::PooledMessage),
        cancel : CancellationToken,
      ) : Nil
        authorized, auth_ctx = authenticate(headers)
        unless authorized
          writer.write_headers(stream_id, ERROR_RESP_HEADERS_BYTES, end_stream: false)
          send_trailers(writer, stream_id, "16", "Unauthenticated")
          return
        end

        resp_comp = negotiate_compression(headers)
        resp_hdrs_bytes = if resp_comp
                            H2Grpc::Hpack.encode_headers([
                              {":status", "200"},
                              {"content-type", "application/grpc"},
                              {"grpc-accept-encoding", "identity, gzip, zstd"},
                              {"grpc-encoding", resp_comp},
                            ])
                          else
                            DEFAULT_RESP_HEADERS_BYTES
                          end

        req_ctx = RequestContext.new(headers, auth_ctx, cancel)
        headers_sent = false

        begin
          RequestContext.with_current(req_ctx) do
            case path
            when PATH_HANDSHAKE
              writer.write_headers(stream_id, resp_hdrs_bytes, end_stream: false)
              headers_sent = true
              # Return empty response stream + grpc-status: 0
            when PATH_GET_FLIGHT_INFO
              desc = FlightDescriptor.from_proto(req_messages[0].bytes)
              info = @service.get_flight_info(desc)
              unless cancel.cancelled?
                stack_buf = uninitialized StaticArray(UInt8, 2048)
                fw = Protobuf::FastWriter.new(stack_buf.to_unsafe, 2048, false)
                begin
                  info.encode_to(Protobuf::FastWriterRef.new(pointerof(fw)))
                  writer.write_unary_grpc_response(
                    stream_id, resp_hdrs_bytes, fw.to_slice, OK_TRAILERS_BYTES, compression: resp_comp
                  )
                ensure
                  fw.free
                end
              end
              return
            when PATH_GET_SCHEMA
              desc = FlightDescriptor.from_proto(req_messages[0].bytes)
              schema_res = @service.get_schema(desc)
              unless cancel.cancelled?
                stack_buf = uninitialized StaticArray(UInt8, 2048)
                fw = Protobuf::FastWriter.new(stack_buf.to_unsafe, 2048, false)
                begin
                  schema_res.encode_to(Protobuf::FastWriterRef.new(pointerof(fw)))
                  writer.write_unary_grpc_response(
                    stream_id, resp_hdrs_bytes, fw.to_slice, OK_TRAILERS_BYTES, compression: resp_comp
                  )
                ensure
                  fw.free
                end
              end
              return
            when PATH_LIST_FLIGHTS
              writer.write_headers(stream_id, resp_hdrs_bytes, end_stream: false)
              headers_sent = true
              criteria = req_messages.empty? ? Criteria.new : Criteria.from_proto(req_messages[0].bytes)
              @service.list_flights(criteria).each do |info|
                break if cancel.cancelled?
                writer.write_grpc_message(stream_id, info.to_proto, compression: resp_comp)
              end
            when PATH_DO_GET
              ticket = Ticket.from_proto(req_messages[0].bytes)
              stream = @service.do_get(ticket)
              begin
                schema_hdr = if stream.is_a?(CachedFlightSchemaStream)
                               stream.cached_flight_schema_header || WireCodec.encode_flight_schema_header(stream.schema)
                             else
                               WireCodec.encode_flight_schema_header(stream.schema)
                             end

                if stream.is_a?(CachedFlightSchemaStream) && stream.bounded_flight_stream? &&
                   writer.peer_initial_window >= 65_535
                  # Fast path for bounded prepared statements: encode batches into pooled
                  # off-GC buffers and coalesce HEADERS + schema + batch(es) + OK trailers
                  # into a single flushed TCP write with zero `FlightData#to_proto` GC churn!
                  owned_bufs = [] of H2Grpc::NativeByteBuffer
                  messages = [{schema_hdr, Bytes.empty}]
                  begin
                    stream.each_batch do |batch|
                      begin
                        break if cancel.cancelled?
                        nbuf = H2Grpc::BufferPool.checkout
                        owned_bufs << nbuf
                        header, body = WireCodec.encode_flight_batch_into(nbuf, batch, @pool)
                        messages << {header, body}
                      ensure
                        batch.release
                      end
                    end
                    unless cancel.cancelled?
                      writer.write_multi_flight_data_response(
                        stream_id, resp_hdrs_bytes, messages, OK_TRAILERS_BYTES, compression: resp_comp
                      )
                      headers_sent = true
                    end
                  ensure
                    owned_bufs.each { |b| H2Grpc::BufferPool.checkin(b) }
                  end
                  return
                end

                writer.write_headers_and_flight_data_message(
                  stream_id, resp_hdrs_bytes, schema_hdr, Bytes.empty, end_stream: false, compression: resp_comp
                )
                headers_sent = true
                # Reuse one checked-out off-GC buffer across all streamed batches in this DoGet
                H2Grpc::BufferPool.with_buffer do |batch_buf|
                  stream.each_batch do |batch|
                    begin
                      break if cancel.cancelled?
                      header, body = WireCodec.encode_flight_batch_into(batch_buf, batch, @pool)
                      writer.write_flight_data_message(stream_id, header, body, compression: resp_comp)
                    ensure
                      batch.release
                    end
                  end
                end
              ensure
                stream.close
              end
            when PATH_DO_PUT
              raise Error.new("DoPut requires at least a schema FlightData message") if req_messages.empty?
              first = FlightData.from_proto(req_messages[0].bytes)
              desc = first.descriptor || FlightDescriptor.new
              schema = WireCodec.decode_schema(first.data_header)
              batches = [] of Arrow::RecordBatch
              begin
                (1...req_messages.size).each do |i|
                  fd_hdr, fd_body = WireCodec.parse_flight_data_slices(req_messages[i].bytes)
                  next if fd_hdr.empty? && fd_body.empty?
                  if !fd_hdr.empty?
                    hdr_type = Arrow::IPC.message_header_type(fd_hdr)
                    next unless hdr_type == Arrow::IPC::MESSAGE_HEADER_RECORD_BATCH
                  end
                  batches << WireCodec.decode_flight_batch(fd_hdr, fd_body, schema, @pool)
                end
                res = @service.do_put(desc, schema, batches)
                unless cancel.cancelled?
                  put_stack_buf = uninitialized StaticArray(UInt8, 512)
                  put_fw = Protobuf::FastWriter.new(put_stack_buf.to_unsafe, 512, false)
                  begin
                    res.encode_to(Protobuf::FastWriterRef.new(pointerof(put_fw)))
                    writer.write_unary_grpc_response(
                      stream_id, resp_hdrs_bytes, put_fw.to_slice, OK_TRAILERS_BYTES, compression: resp_comp
                    )
                  ensure
                    put_fw.free
                  end
                end
                return
              rescue ex
                batches.each(&.release)
                raise ex
              end
            when PATH_DO_ACTION
              writer.write_headers(stream_id, resp_hdrs_bytes, end_stream: false)
              headers_sent = true
              action = Action.from_proto(req_messages[0].bytes)
              @service.do_action(action).each do |res|
                break if cancel.cancelled?
                writer.write_grpc_message(stream_id, res.to_proto, compression: resp_comp)
              end
            else
              raise UnsupportedError.new("Unknown Flight RPC path: #{path.inspect}")
            end
          end

          unless cancel.cancelled?
            writer.write_headers(stream_id, OK_TRAILERS_BYTES, end_stream: true)
          end
        rescue ex : CancelledError
          unless writer.closed?
            writer.write_headers(stream_id, resp_hdrs_bytes, end_stream: false) unless headers_sent
            send_trailers(writer, stream_id, "1", ex.message || "Query cancelled") rescue nil
          end
        rescue ex
          unless writer.closed? || cancel.cancelled?
            writer.write_headers(stream_id, resp_hdrs_bytes, end_stream: false) unless headers_sent
            send_trailers(writer, stream_id, "13", ex.message || ex.class.name) rescue nil
          end
        end
      end

      private def send_trailers(
        writer : H2Grpc::ConnectionWriter,
        stream_id : UInt32,
        status : String,
        message : String,
      ) : Nil
        hdrs = [{"grpc-status", status}]
        hdrs << {"grpc-message", message} unless message.empty?
        H2Grpc::Hpack.with_encoded_headers(hdrs) do |encoded|
          writer.write_headers(stream_id, encoded, end_stream: true)
        end
      end
    end

    # Multiplexed, streaming HTTP/2 (h2c & h2/TLS/mTLS) gRPC Arrow Flight client.
    #
    # Uses a background connection reader fiber dispatching response frames into
    # per-stream bounded `Channel`s so `do_get` streams batches incrementally
    # without buffering entire result sets in memory, while honoring RFC 7540
    # connection & per-stream flow control.
    class FlightClient
      private struct StreamTrailer
        getter status : String
        getter message : String

        def initialize(@status : String, @message : String)
        end
      end

      private alias StreamEvent = H2Grpc::PooledMessage | StreamTrailer | Exception

      private class StreamReceiver
        getter decoder : H2Grpc::GrpcMessageDecoder
        property grpc_status : String? = nil
        property grpc_message : String = ""
        property on_window_update : Proc(UInt32, Nil)? = nil

        @mutex = Sync::Mutex.new
        @decoder_mutex = Sync::Mutex.new
        @queue = Deque({StreamEvent, UInt32}).new
        @notify = Channel(Nil).new(1)
        @closed = false
        @pending_partial_bytes : UInt32 = 0_u32
        @consumed_unacked_bytes : UInt32 = 0_u32
        @window_threshold : UInt32

        def initialize(
          capacity : Int32,
          max_message_bytes : Int32,
          max_decompressed_bytes : Int32,
          initial_window : UInt32 = H2Grpc::DEFAULT_LOCAL_WINDOW,
          @on_window_update : Proc(UInt32, Nil)? = nil,
        )
          _ = capacity
          @decoder = H2Grpc::GrpcMessageDecoder.new(
            max_message_bytes: max_message_bytes,
            max_decompressed_bytes: max_decompressed_bytes,
          )
          @window_threshold = Math.max(1_u32, initial_window // 2_u32)
        end

        def closed? : Bool
          @mutex.synchronize { @closed }
        end

        def send_event(ev : StreamEvent, wire_bytes : UInt32 = 0_u32) : Bool
          accepted = @mutex.synchronize do
            return false if @closed
            @queue << {ev, wire_bytes}
            signal_locked
            true
          end
          if !accepted && ev.is_a?(H2Grpc::PooledMessage)
            ev.release
          end
          accepted
        end

        # Decodes DATA frame payload into owned off-GC `PooledMessage`s and enqueues
        # any completed messages without ever blocking the HTTP/2 reader fiber.
        def push_data_frame(raw_frame_len : UInt32, data : Bytes, end_stream : Bool) : Bool
          first_msg : H2Grpc::PooledMessage? = nil
          extra_msgs : Array(H2Grpc::PooledMessage)? = nil
          begin
            unless data.empty?
              @decoder_mutex.synchronize do
                @decoder.push_and_each_pooled_message(data) do |m|
                  if first_msg.nil?
                    first_msg = m
                  else
                    arr = extra_msgs
                    unless arr
                      arr = [first_msg.not_nil!]
                      extra_msgs = arr
                    end
                    arr << m
                  end
                end
                @decoder.close if end_stream
              end
            else
              @decoder_mutex.synchronize { @decoder.close } if end_stream
            end
          rescue ex
            if arr = extra_msgs
              arr.each(&.release)
            elsif fm = first_msg
              fm.release
            end
            @decoder_mutex.synchronize { @decoder.close }
            raise ex
          end

          window_inc = 0_u32
          ok = @mutex.synchronize do
            if @closed
              false
            else
              if raw_frame_len > 0_u32
                @pending_partial_bytes &+= raw_frame_len
              end

              if arr = extra_msgs
                total_wire = @pending_partial_bytes
                @pending_partial_bytes = 0_u32
                per_msg = total_wire // arr.size.to_u32
                rem = total_wire % arr.size.to_u32
                arr.each_with_index do |m, idx|
                  w = idx == arr.size - 1 ? (per_msg + rem) : per_msg
                  @queue << {m.as(StreamEvent), w}
                end
                signal_locked
              elsif fm = first_msg
                total_wire = @pending_partial_bytes
                @pending_partial_bytes = 0_u32
                @queue << {fm.as(StreamEvent), total_wire}
                signal_locked
              end

              if end_stream
                @closed = true
                @pending_partial_bytes = 0_u32
                @consumed_unacked_bytes = 0_u32
                if st = @grpc_status
                  @queue << {StreamTrailer.new(st, @grpc_message).as(StreamEvent), 0_u32}
                end
                signal_locked
              elsif @queue.empty? && (@consumed_unacked_bytes + @pending_partial_bytes) >= @window_threshold
                window_inc = @consumed_unacked_bytes + @pending_partial_bytes
                @consumed_unacked_bytes = 0_u32
                @pending_partial_bytes = 0_u32
              end

              true
            end
          end

          unless ok
            if arr = extra_msgs
              arr.each(&.release)
            elsif fm = first_msg
              fm.release
            end
            @decoder_mutex.synchronize { @decoder.close }
            return false
          end

          if window_inc > 0_u32
            @on_window_update.try(&.call(window_inc))
          end
          true
        end

        def receive?(timeout : Time::Span? = nil) : StreamEvent?
          deadline = timeout.try { |t| Time.instant + t }

          loop do
            ev : StreamEvent? = nil
            found = false
            done = false
            window_inc = 0_u32

            @mutex.synchronize do
              if item = @queue.shift?
                ev, wire_bytes = item
                found = true
                if !@closed && wire_bytes > 0_u32
                  @consumed_unacked_bytes &+= wire_bytes
                  if @consumed_unacked_bytes >= @window_threshold
                    window_inc = @consumed_unacked_bytes
                    @consumed_unacked_bytes = 0_u32
                  end
                end
              elsif @closed
                done = true
              else
                total_pending = @consumed_unacked_bytes + @pending_partial_bytes
                if total_pending >= @window_threshold
                  window_inc = total_pending
                  @consumed_unacked_bytes = 0_u32
                  @pending_partial_bytes = 0_u32
                end
              end
            end

            if window_inc > 0_u32
              @on_window_update.try(&.call(window_inc))
            end

            return ev if found
            return nil if done

            if dl = deadline
              rem = dl - Time.instant
              if rem <= Time::Span.zero
                raise IO::TimeoutError.new("Flight stream read timed out")
              end
              select
              when @notify.receive
              when timeout(rem)
                raise IO::TimeoutError.new("Flight stream read timed out")
              end
            else
              @notify.receive
            end
          end
        end

        def finish(status : String? = nil, message : String? = nil) : Nil
          @decoder_mutex.synchronize { @decoder.close }
          @mutex.synchronize do
            return if @closed
            @closed = true
            @pending_partial_bytes = 0_u32
            @consumed_unacked_bytes = 0_u32
            st = status || @grpc_status
            msg = message || @grpc_message
            if st
              @queue << {StreamTrailer.new(st, msg).as(StreamEvent), 0_u32}
            end
            signal_locked
          end
        end

        def fail(ex : Exception) : Nil
          @decoder_mutex.synchronize { @decoder.close }
          @mutex.synchronize do
            return if @closed
            @closed = true
            @pending_partial_bytes = 0_u32
            @consumed_unacked_bytes = 0_u32
            @queue << {ex.as(StreamEvent), 0_u32}
            signal_locked
          end
        end

        def cancel_and_drain : Nil
          drained : Array(H2Grpc::PooledMessage)? = nil
          @mutex.synchronize do
            @closed = true
            while item = @queue.shift?
              if (ev = item[0]).is_a?(H2Grpc::PooledMessage)
                list = drained ||= [] of H2Grpc::PooledMessage
                list << ev
              end
            end
            @pending_partial_bytes = 0_u32
            @consumed_unacked_bytes = 0_u32
            signal_locked
          end
          drained.try(&.each(&.release))
          @decoder_mutex.synchronize { @decoder.close }
        end

        private def signal_locked : Nil
          select
          when @notify.send(nil)
          else
          end
        end
      end

      @@tls_alpn_mutex = Sync::Mutex.new

      protected def self.configure_tls_alpn(tls_ctx : OpenSSL::SSL::Context::Client) : Nil
        @@tls_alpn_mutex.synchronize do
          tls_ctx.alpn_protocol = "h2"
        end
      end

      # Optional bearer authentication token sent in the `authorization` header.
      getter auth_token : String?
      # Default custom HTTP/2 headers attached to every RPC request.
      getter headers : Hash(String, String)
      # Optional request compression algorithm (`"gzip"`, `"zstd"`, or `nil`).
      getter compression : String?
      # Optional per-stream read timeout.
      getter read_timeout : Time::Span?
      # Maximum permitted compressed gRPC message size in bytes.
      getter max_message_bytes : Int32
      # Maximum permitted decompressed gRPC message size in bytes.
      getter max_decompressed_bytes : Int32
      # Maximum HTTP/2 frame payload size in bytes.
      getter max_frame_size : UInt32
      # Initial HTTP/2 per-stream flow-control window size in bytes.
      getter initial_window : UInt32

      @io : IO
      @raw_socket : TCPSocket?
      @scheme : String
      @writer : H2Grpc::ConnectionWriter
      @next_stream_id : UInt32 = 1_u32
      @stream_id_mutex = Sync::Mutex.new
      @streams_mutex = Sync::Mutex.new
      @streams = {} of UInt32 => StreamReceiver
      @hpack_decoder = H2Grpc::Hpack::Decoder.new
      @closed = Atomic(Bool).new(false)
      @stream_channel_capacity : Int32
      @cached_req_headers = {} of String => Bytes

      # Opens a multiplexed HTTP/2 gRPC connection to an Arrow Flight server at `host:port`.
      #
      # ```
      # client = Arrow::Flight::FlightClient.connect("127.0.0.1", 8815, auth_token: "secret")
      # begin
      #   flights = client.list_flights
      #   puts "Found #{flights.size} flights"
      # ensure
      #   client.close
      # end
      # ```
      def self.connect(
        host : String,
        port : Int32,
        tls_context : OpenSSL::SSL::Context::Client? = nil,
        auth_token : String? = nil,
        headers : Hash(String, String) = {} of String => String,
        read_timeout : Time::Span? = nil,
        write_timeout : Time::Span? = nil,
        compression : String? = nil,
        max_message_bytes : Int32 = H2Grpc::DEFAULT_MAX_MESSAGE_BYTES,
        max_decompressed_bytes : Int32 = H2Grpc::DEFAULT_MAX_DECOMPRESSED_BYTES,
        initial_window : UInt32 = H2Grpc::DEFAULT_LOCAL_WINDOW,
        max_frame_size : UInt32 = H2Grpc::DEFAULT_MAX_FRAME_SIZE,
        stream_channel_capacity : Int32 = 16,
        configure_alpn : Bool = true,
      ) : FlightClient
        tcp = TCPSocket.new(host, port, connect_timeout: read_timeout)
        tcp.tcp_nodelay = true
        tcp.sync = false
        tcp.buffer_size = 262_144
        tcp.write_timeout = write_timeout if write_timeout

        if tls_ctx = tls_context
          configure_tls_alpn(tls_ctx) if configure_alpn
          tcp.read_timeout = read_timeout if read_timeout
          ssl = OpenSSL::SSL::Socket::Client.new(tcp, tls_ctx, hostname: host)
          ssl.sync = false
          ssl.buffer_size = 65_536
          # Enforce read_timeout per-stream in StreamReceiver rather than on the
          # shared multiplexed TCP socket so one timed-out stream never kills sibling streams.
          tcp.read_timeout = nil
          new(
            ssl,
            raw_socket: tcp,
            scheme: "https",
            auth_token: auth_token,
            headers: headers,
            read_timeout: read_timeout,
            write_timeout: write_timeout,
            compression: compression,
            max_message_bytes: max_message_bytes,
            max_decompressed_bytes: max_decompressed_bytes,
            initial_window: initial_window,
            max_frame_size: max_frame_size,
            stream_channel_capacity: stream_channel_capacity,
          )
        else
          new(
            tcp,
            raw_socket: tcp,
            scheme: "http",
            auth_token: auth_token,
            headers: headers,
            read_timeout: read_timeout,
            write_timeout: write_timeout,
            compression: compression,
            max_message_bytes: max_message_bytes,
            max_decompressed_bytes: max_decompressed_bytes,
            initial_window: initial_window,
            max_frame_size: max_frame_size,
            stream_channel_capacity: stream_channel_capacity,
          )
        end
      end

      # Creates a `FlightClient` over an already-connected `io` transport, sends the
      # HTTP/2 connection preface and SETTINGS frame, and spawns the background reader fiber.
      def initialize(
        @io : IO,
        @raw_socket : TCPSocket? = nil,
        @scheme : String = "http",
        @auth_token : String? = nil,
        headers : Hash(String, String) = {} of String => String,
        @read_timeout : Time::Span? = nil,
        write_timeout : Time::Span? = nil,
        @compression : String? = nil,
        @max_message_bytes : Int32 = H2Grpc::DEFAULT_MAX_MESSAGE_BYTES,
        @max_decompressed_bytes : Int32 = H2Grpc::DEFAULT_MAX_DECOMPRESSED_BYTES,
        @initial_window : UInt32 = H2Grpc::DEFAULT_LOCAL_WINDOW,
        @max_frame_size : UInt32 = H2Grpc::DEFAULT_MAX_FRAME_SIZE,
        @stream_channel_capacity : Int32 = 16,
      )
        @headers = headers.dup
        if sock = @io.as?(TCPSocket)
          @raw_socket ||= sock
          sock.tcp_nodelay = true
          sock.sync = false
          sock.buffer_size = 262_144
        end
        [PATH_HANDSHAKE, PATH_GET_FLIGHT_INFO, PATH_GET_SCHEMA, PATH_LIST_FLIGHTS, PATH_DO_GET, PATH_DO_PUT, PATH_DO_ACTION].each do |p|
          @cached_req_headers[p] = H2Grpc::Hpack.encode_headers(build_request_headers(p, nil))
        end
        @max_frame_size = @max_frame_size.clamp(H2Grpc::MIN_MAX_FRAME_SIZE, H2Grpc::MAX_MAX_FRAME_SIZE)
        @writer = H2Grpc::ConnectionWriter.new(@io, write_timeout: write_timeout)
        @writer.write_raw_preface_and_settings(
          initial_window: @initial_window,
          max_frame_size: @max_frame_size
        )
        start_reader_fiber
      end

      # Returns `true` if this client connection has been closed.
      def closed? : Bool
        @closed.get
      end

      # Returns `true` if this client connection is open and its HTTP/2 writer is healthy.
      def healthy? : Bool
        !@closed.get && !@writer.closed?
      end

      # Requests `FlightInfo` (schema and endpoints) for `descriptor` via `GetFlightInfo`.
      def get_flight_info(
        descriptor : FlightDescriptor,
        headers : Hash(String, String)? = nil,
      ) : FlightInfo
        stack_buf = uninitialized StaticArray(UInt8, 2048)
        fw = Protobuf::FastWriter.new(stack_buf.to_unsafe, 2048, false)
        begin
          descriptor.encode_to(Protobuf::FastWriterRef.new(pointerof(fw)))
          unary_rpc(PATH_GET_FLIGHT_INFO, fw.to_slice, headers) do |resp_bytes|
            FlightInfo.from_proto(resp_bytes)
          end
        ensure
          fw.free
        end
      end

      # Requests only the serialized schema for `descriptor` via `GetSchema`.
      def get_schema(
        descriptor : FlightDescriptor,
        headers : Hash(String, String)? = nil,
      ) : SchemaResult
        stack_buf = uninitialized StaticArray(UInt8, 2048)
        fw = Protobuf::FastWriter.new(stack_buf.to_unsafe, 2048, false)
        begin
          descriptor.encode_to(Protobuf::FastWriterRef.new(pointerof(fw)))
          unary_rpc(PATH_GET_SCHEMA, fw.to_slice, headers) do |resp_bytes|
            SchemaResult.from_proto(resp_bytes)
          end
        ensure
          fw.free
        end
      end

      # Lists available flights matching `criteria` via `ListFlights`.
      def list_flights(
        criteria : Criteria = Criteria.new,
        headers : Hash(String, String)? = nil,
      ) : Array(FlightInfo)
        stack_buf = uninitialized StaticArray(UInt8, 1024)
        fw = Protobuf::FastWriter.new(stack_buf.to_unsafe, 1024, false)
        begin
          criteria.encode_to(Protobuf::FastWriterRef.new(pointerof(fw)))
          stream_rpc_map(PATH_LIST_FLIGHTS, fw.to_slice, headers) do |resp_bytes|
            FlightInfo.from_proto(resp_bytes)
          end
        ensure
          fw.free
        end
      end

      # Invokes a server action via `DoAction` and returns all streamed `ActionResult`s.
      def do_action(
        action : Action,
        headers : Hash(String, String)? = nil,
      ) : Array(ActionResult)
        stack_buf = uninitialized StaticArray(UInt8, 2048)
        fw = Protobuf::FastWriter.new(stack_buf.to_unsafe, 2048, false)
        begin
          action.encode_to(Protobuf::FastWriterRef.new(pointerof(fw)))
          stream_rpc_map(PATH_DO_ACTION, fw.to_slice, headers) do |resp_bytes|
            ActionResult.from_proto(resp_bytes)
          end
        ensure
          fw.free
        end
      end

      # Executes `DoGet` and returns the raw decoded `FlightData` messages
      # (useful for protocols that carry custom `app_metadata` frames).
      def do_get_raw(
        ticket : Ticket,
        headers : Hash(String, String)? = nil,
      ) : Array(FlightData)
        msgs = unary_or_server_stream(PATH_DO_GET, [ticket.to_proto], headers)
        msgs.map { |b| FlightData.from_proto(b) }
      end

      # Executes `DoGet` and returns a true incremental streaming `Arrow::BatchStream`
      # decoding batches on-the-fly from a bounded `Channel` into `pool`.
      def do_get_stream(
        ticket : Ticket,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        headers : Hash(String, String)? = nil,
        on_close : Proc(Nil)? = nil,
        known_schema : Arrow::Schema? = nil,
      ) : Arrow::BatchStream
        do_get(ticket, pool, headers: headers, on_close: on_close, known_schema: known_schema)
      end

      # Executes `DoGet` for `ticket` and returns an incremental `Arrow::BatchStream`.
      def do_get(
        ticket : Ticket,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        headers : Hash(String, String)? = nil,
        on_close : Proc(Nil)? = nil,
        known_schema : Arrow::Schema? = nil,
      ) : Arrow::BatchStream
        sid, receiver = begin
          stack_buf = uninitialized StaticArray(UInt8, 1024)
          fw = Protobuf::FastWriter.new(stack_buf.to_unsafe, 1024, false)
          begin
            ticket.encode_to(Protobuf::FastWriterRef.new(pointerof(fw)))
            open_stream_and_send(PATH_DO_GET, fw.to_slice, headers)
          ensure
            fw.free
          end
        rescue ex
          on_close.try(&.call)
          raise ex
        end

        first_event = begin
          receiver.receive?(@read_timeout)
        rescue ex
          cancel_stream(sid, receiver)
          on_close.try(&.call)
          raise ex
        end
        case first_event
        when H2Grpc::PooledMessage
          schema = begin
            if ks = known_schema
              ks
            else
              schema_hdr, _ = WireCodec.parse_flight_data_slices(first_event.bytes)
              WireCodec.decode_schema(schema_hdr)
            end
          ensure
            first_event.release
          end
          StreamingFlightClientStream.new(schema, receiver, sid, self, pool, on_close)
        when StreamTrailer
          cleanup_stream(sid, receiver)
          on_close.try(&.call)
          unless first_event.status == "0"
            raise Error.new("Flight RPC #{PATH_DO_GET} failed (grpc-status=#{first_event.status}): #{first_event.message}")
          end
          raise Error.new("DoGet returned no schema FlightData")
        when Exception
          cleanup_stream(sid, receiver)
          on_close.try(&.call)
          raise first_event
        else
          cleanup_stream(sid, receiver)
          on_close.try(&.call)
          raise Error.new("Flight server closed connection unexpectedly during DoGet")
        end
      end

      # Streams batches from `stream` to the server via `DoPut`, releasing each
      # local batch as soon as it is transmitted.
      def do_put(
        descriptor : FlightDescriptor,
        stream : Arrow::BatchStream,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        headers : Hash(String, String)? = nil,
      ) : Array(PutResult)
        sid, receiver = open_stream(PATH_DO_PUT, headers)
        begin
          schema_fd = FlightData.new(
            descriptor: descriptor,
            data_header: WireCodec.encode_flight_schema_header(stream.schema)
          )
          @writer.write_grpc_message(sid, schema_fd.to_proto, end_stream: false, compression: @compression)

          H2Grpc::BufferPool.with_buffer do |batch_buf|
            stream.each_batch do |batch|
              begin
                header, body = WireCodec.encode_flight_batch_into(batch_buf, batch, pool)
                @writer.write_flight_data_message(
                  sid,
                  header,
                  body,
                  end_stream: false,
                  compression: @compression
                )
              ensure
                batch.release
              end
            end
          end

          # Terminate request stream cleanly
          @writer.write_data(sid, Bytes.empty, end_stream: true)
          collect_stream_messages(PATH_DO_PUT, sid, receiver).map { |b| PutResult.from_proto(b) }
        rescue ex
          cancel_stream(sid, receiver)
          raise ex
        end
      end

      # Sends an HTTP/2 `GOAWAY`, closes the underlying transport, and fails any active streams.
      def close : Nil
        return if @closed.swap(true)
        @writer.write_goaway(0_u32, H2Grpc::ERR_NO_ERROR) rescue nil
        @writer.close
        @io.close rescue nil
        @raw_socket.try { |s| s.close rescue nil }
        fail_all_streams(Error.new("FlightClient closed"))
      end

      protected def cancel_stream(sid : UInt32, receiver : StreamReceiver) : Nil
        existed = @streams_mutex.synchronize { @streams.delete(sid) != nil }
        receiver.cancel_and_drain
        @writer.finish_stream(sid)
        if existed && !@closed.get
          @writer.write_rst_stream(sid, H2Grpc::ERR_CANCEL) rescue nil
        end
      end

      protected def finish_stream_local(sid : UInt32) : Nil
        @streams_mutex.synchronize { @streams.delete(sid) }
        @writer.finish_stream(sid)
      end

      private def next_stream_id : UInt32
        @stream_id_mutex.synchronize do
          sid = @next_stream_id
          @next_stream_id += 2_u32
          sid
        end
      end

      private def build_request_headers(
        path : String,
        extra_headers : Hash(String, String)?,
      ) : Array({String, String})
        hdrs = [
          {":method", "POST"},
          {":scheme", @scheme},
          {":path", path},
          {"content-type", "application/grpc"},
          {"te", "trailers"},
          {"grpc-accept-encoding", "identity, gzip, zstd"},
        ]
        if comp = @compression
          hdrs << {"grpc-encoding", comp}
        end
        if tok = @auth_token
          hdrs << {"authorization", tok.starts_with?("Bearer ") ? tok : "Bearer #{tok}"}
        end
        @headers.each do |k, v|
          hdrs << {k.downcase, v}
        end
        if extra = extra_headers
          extra.each do |k, v|
            hdrs << {k.downcase, v}
          end
        end
        hdrs
      end

      private def encoded_request_headers(
        path : String,
        extra_headers : Hash(String, String)?,
      ) : Bytes
        if extra_headers.nil?
          if cached = @cached_req_headers[path]?
            return cached
          end
        end
        H2Grpc::Hpack.encode_headers(build_request_headers(path, extra_headers))
      end

      private def open_stream(
        path : String,
        extra_headers : Hash(String, String)?,
      ) : {UInt32, StreamReceiver}
        raise IO::Error.new("FlightClient connection is closed") if @closed.get
        encoded_hdrs = encoded_request_headers(path, extra_headers)
        receiver = StreamReceiver.new(
          @stream_channel_capacity,
          @max_message_bytes,
          @max_decompressed_bytes,
          initial_window: @initial_window,
        )

        # Allocate stream ID and transmit opening HEADERS atomically under
        # `@stream_id_mutex` so client-initiated HTTP/2 stream IDs arrive on the
        # wire in strictly increasing order (RFC 7540 Section 5.1.1) even under
        # high-concurrency multi-threaded multiplexing.
        sid = @stream_id_mutex.synchronize do
          raise IO::Error.new("FlightClient connection is closed") if @closed.get
          s = @next_stream_id
          @next_stream_id += 2_u32
          receiver.on_window_update = ->(inc : UInt32) do
            unless @closed.get
              @writer.write_window_update(s, inc) rescue nil
            end
            nil
          end
          @streams_mutex.synchronize { @streams[s] = receiver }
          @writer.register_stream(s)
          begin
            @writer.write_headers(s, encoded_hdrs, end_stream: false)
          rescue ex
            cleanup_stream(s, receiver)
            raise ex
          end
          s
        end

        {sid, receiver}
      end

      # Opens a stream and writes HEADERS + single gRPC DATA(END_STREAM) in one flushed write.
      private def open_stream_and_send(
        path : String,
        proto_bytes : Bytes,
        extra_headers : Hash(String, String)?,
      ) : {UInt32, StreamReceiver}
        raise IO::Error.new("FlightClient connection is closed") if @closed.get
        encoded_hdrs = encoded_request_headers(path, extra_headers)
        receiver = StreamReceiver.new(
          @stream_channel_capacity,
          @max_message_bytes,
          @max_decompressed_bytes,
          initial_window: @initial_window,
        )

        sid = @stream_id_mutex.synchronize do
          raise IO::Error.new("FlightClient connection is closed") if @closed.get
          s = @next_stream_id
          @next_stream_id += 2_u32
          receiver.on_window_update = ->(inc : UInt32) do
            unless @closed.get
              @writer.write_window_update(s, inc) rescue nil
            end
            nil
          end
          @streams_mutex.synchronize { @streams[s] = receiver }
          @writer.register_stream(s)
          begin
            @writer.write_headers_and_grpc_message(
              s, encoded_hdrs, proto_bytes, end_stream: true, compression: @compression
            )
          rescue ex
            cleanup_stream(s, receiver)
            raise ex
          end
          s
        end

        {sid, receiver}
      end

      private def cleanup_stream(sid : UInt32, receiver : StreamReceiver) : Nil
        @streams_mutex.synchronize { @streams.delete(sid) }
        @writer.finish_stream(sid)
        receiver.cancel_and_drain
      end

      private def unary_rpc(
        path : String,
        req_proto : Bytes,
        extra_headers : Hash(String, String)? = nil,
        & : Bytes -> T
      ) : T forall T
        sid, receiver = open_stream_and_send(path, req_proto, extra_headers)
        begin
          result : T? = nil
          got_result = false
          loop do
            ev = receiver.receive?(@read_timeout)
            case ev
            when H2Grpc::PooledMessage
              begin
                unless got_result
                  result = yield ev.bytes
                  got_result = true
                end
              ensure
                ev.release
              end
            when StreamTrailer
              finish_stream_local(sid)
              unless ev.status == "0"
                raise Error.new("Flight RPC #{path} failed (grpc-status=#{ev.status}): #{ev.message}")
              end
              raise Error.new("Flight unary RPC #{path} returned no response message") unless got_result
              return result.as(T)
            when Exception
              finish_stream_local(sid)
              raise ev
            else
              finish_stream_local(sid)
              raise Error.new("Flight server closed connection unexpectedly during #{path}")
            end
          end
        rescue ex
          cancel_stream(sid, receiver)
          raise ex
        end
      end

      private def stream_rpc_map(
        path : String,
        req_proto : Bytes,
        extra_headers : Hash(String, String)? = nil,
        & : Bytes -> T
      ) : Array(T) forall T
        sid, receiver = open_stream_and_send(path, req_proto, extra_headers)
        begin
          results = [] of T
          loop do
            ev = receiver.receive?(@read_timeout)
            case ev
            when H2Grpc::PooledMessage
              begin
                results << yield ev.bytes
              ensure
                ev.release
              end
            when StreamTrailer
              finish_stream_local(sid)
              unless ev.status == "0"
                raise Error.new("Flight RPC #{path} failed (grpc-status=#{ev.status}): #{ev.message}")
              end
              return results
            when Exception
              finish_stream_local(sid)
              raise ev
            else
              finish_stream_local(sid)
              raise Error.new("Flight server closed connection unexpectedly during #{path}")
            end
          end
        rescue ex
          cancel_stream(sid, receiver)
          raise ex
        end
      end

      private def unary_or_server_stream(
        path : String,
        req_protos : Array(Bytes),
        extra_headers : Hash(String, String)? = nil,
      ) : Array(Bytes)
        if req_protos.size == 1
          sid, receiver = open_stream_and_send(path, req_protos[0], extra_headers)
          begin
            return collect_stream_messages(path, sid, receiver)
          rescue ex
            cancel_stream(sid, receiver)
            raise ex
          end
        end

        sid, receiver = open_stream(path, extra_headers)
        begin
          if req_protos.empty?
            @writer.write_data(sid, Bytes.empty, end_stream: true)
          else
            req_protos.each_with_index do |proto, idx|
              is_last = (idx == req_protos.size - 1)
              @writer.write_grpc_message(sid, proto, end_stream: is_last, compression: @compression)
            end
          end

          collect_stream_messages(path, sid, receiver)
        rescue ex
          cancel_stream(sid, receiver)
          raise ex
        end
      end

      private def collect_stream_messages(
        path : String,
        sid : UInt32,
        receiver : StreamReceiver,
      ) : Array(Bytes)
        responses = [] of Bytes
        loop do
          ev = receiver.receive?(@read_timeout)
          case ev
          when H2Grpc::PooledMessage
            begin
              responses << ev.to_gc_bytes
            ensure
              ev.release
            end
          when StreamTrailer
            finish_stream_local(sid)
            unless ev.status == "0"
              raise Error.new("Flight RPC #{path} failed (grpc-status=#{ev.status}): #{ev.message}")
            end
            return responses
          when Exception
            finish_stream_local(sid)
            raise ev
          else
            finish_stream_local(sid)
            raise Error.new("Flight server closed connection unexpectedly during #{path}")
          end
        end
      end

      private def start_reader_fiber : Nil
        spawn(name: "flight-client-reader") do
          pending_hdr_stream : UInt32? = nil
          pending_hdr_end_stream = false
          frame_scratch = H2Grpc::BufferPool.checkout(65_536)
          pending_hdr_buf = H2Grpc::BufferPool.checkout(1024)
          conn_unacked_rx = 0_u32
          conn_window_threshold = Math.max(1_u32, @initial_window // 2_u32)

          begin
            loop do
              break if @closed.get
              frame = H2Grpc.read_frame_into(@io, frame_scratch, max_frame_size: @max_frame_size.to_i32)
              break unless frame

              case frame.type
              when H2Grpc::FRAME_SETTINGS
                unless frame.ack?
                  entries = H2Grpc.parse_settings(frame.payload)
                  @writer.on_peer_settings(entries)
                  entries.each do |id, val|
                    if id == H2Grpc::SETTINGS_HEADER_TABLE_SIZE
                      @hpack_decoder.update_max_table_size(val.to_i32)
                    end
                  end
                  @writer.write_settings_ack
                end
              when H2Grpc::FRAME_PING
                @writer.write_ping_ack(frame.payload) unless frame.ack?
              when H2Grpc::FRAME_WINDOW_UPDATE
                inc = H2Grpc.parse_window_update(frame.payload)
                @writer.on_window_update(frame.stream_id, inc)
              when H2Grpc::FRAME_GOAWAY
                break
              when H2Grpc::FRAME_PRIORITY
                # ignored
              when H2Grpc::FRAME_RST_STREAM
                code = H2Grpc.parse_rst_stream(frame.payload)
                @writer.on_stream_reset(frame.stream_id)
                if rec = @streams_mutex.synchronize { @streams.delete(frame.stream_id) }
                  rec.fail(Error.new("Flight stream #{frame.stream_id} reset by server (error_code=#{code})"))
                end
              when H2Grpc::FRAME_HEADERS
                frag = H2Grpc.strip_headers_payload(frame)
                if frame.end_headers?
                  decoded_hdrs = @hpack_decoder.decode(frag)
                  apply_response_headers(frame.stream_id, decoded_hdrs, frame.end_stream?)
                else
                  pending_hdr_stream = frame.stream_id
                  pending_hdr_end_stream = frame.end_stream?
                  pending_hdr_buf.clear
                  pending_hdr_buf.write(frag)
                end
              when H2Grpc::FRAME_CONTINUATION
                next unless pending_hdr_stream == frame.stream_id
                pending_hdr_buf.write(frame.payload)
                if frame.end_headers?
                  decoded_hdrs = @hpack_decoder.decode(pending_hdr_buf.to_slice)
                  end_stream = pending_hdr_end_stream
                  pending_hdr_stream = nil
                  pending_hdr_end_stream = false
                  pending_hdr_buf.clear
                  apply_response_headers(frame.stream_id, decoded_hdrs, end_stream)
                end
              when H2Grpc::FRAME_DATA
                raw_len = frame.payload.size.to_u32
                if raw_len > 0_u32
                  # Coalesce connection-level WINDOW_UPDATEs (stream 0) to replenish
                  # at half-window threshold rather than per-16KB frame.
                  conn_unacked_rx &+= raw_len
                  if conn_unacked_rx >= conn_window_threshold
                    @writer.write_window_update(0_u32, conn_unacked_rx)
                    conn_unacked_rx = 0_u32
                  end
                end
                if rec = @streams_mutex.synchronize { @streams[frame.stream_id]? }
                  begin
                    data = frame.payload.size > 0 ? H2Grpc.strip_data_payload(frame) : Bytes.empty
                    @streams_mutex.synchronize { @streams.delete(frame.stream_id) } if frame.end_stream?
                    rec.push_data_frame(frame.payload.size.to_u32, data, frame.end_stream?)
                  rescue ex
                    @streams_mutex.synchronize { @streams.delete(frame.stream_id) }
                    rec.fail(ex)
                  end
                end
              end
            end

            @closed.set(true)
            @writer.close
            fail_all_streams(IO::EOFError.new("Flight server closed connection"))
          rescue ex
            @closed.set(true)
            @writer.close
            fail_all_streams(ex)
          ensure
            H2Grpc::BufferPool.checkin(frame_scratch)
            H2Grpc::BufferPool.checkin(pending_hdr_buf)
          end
        end
      end

      private def apply_response_headers(
        stream_id : UInt32,
        decoded_hdrs : Hash(String, String),
        end_stream : Bool,
      ) : Nil
        rec = @streams_mutex.synchronize { @streams[stream_id]? }
        return unless rec

        if enc = decoded_hdrs["grpc-encoding"]?
          rec.decoder.encoding = enc
          rec.decoder.gzip = (enc == "gzip")
        end
        if st = decoded_hdrs["grpc-status"]?
          rec.grpc_status = st
        end
        if msg = decoded_hdrs["grpc-message"]?
          rec.grpc_message = msg
        end
        if end_stream
          @streams_mutex.synchronize { @streams.delete(stream_id) }
          rec.finish
        end
      end

      private def fail_all_streams(ex : Exception) : Nil
        remaining = @streams_mutex.synchronize do
          list = @streams.values
          @streams.clear
          list
        end
        remaining.each(&.fail(ex))
      end

      # Incremental streaming `Arrow::BatchStream` pulling `FlightData` frames from
      # a bounded per-stream channel as they arrive over HTTP/2.
      private class StreamingFlightClientStream
        include Arrow::BatchStream

        getter schema : Arrow::Schema

        @receiver : StreamReceiver
        @stream_id : UInt32
        @client : FlightClient
        @pool : Arrow::MemoryPool
        @on_close : Proc(Nil)?
        @finished = false
        @closed = false

        def initialize(
          @schema : Arrow::Schema,
          @receiver : StreamReceiver,
          @stream_id : UInt32,
          @client : FlightClient,
          @pool : Arrow::MemoryPool,
          @on_close : Proc(Nil)? = nil,
        )
        end

        def next_batch : Arrow::RecordBatch?
          return nil if @closed || @finished

          loop do
            ev = begin
              @receiver.receive?(@client.read_timeout)
            rescue ex
              @finished = true
              close_internal(cancelled: true)
              raise ex
            end
            case ev
            when H2Grpc::PooledMessage
              begin
                fd_hdr, fd_body = WireCodec.parse_flight_data_slices(ev.bytes)
                next if fd_hdr.empty? && fd_body.empty?
                if !fd_hdr.empty?
                  hdr_type = Arrow::IPC.message_header_type(fd_hdr)
                  next unless hdr_type == Arrow::IPC::MESSAGE_HEADER_RECORD_BATCH
                end
                return WireCodec.decode_flight_batch(fd_hdr, fd_body, @schema, @pool)
              ensure
                ev.release
              end
            when StreamTrailer
              @finished = true
              @client.finish_stream_local(@stream_id)
              unless ev.status == "0"
                close_internal(cancelled: false)
                raise Error.new("Flight RPC #{PATH_DO_GET} failed (grpc-status=#{ev.status}): #{ev.message}")
              end
              close_internal(cancelled: false)
              return nil
            when Exception
              @finished = true
              @client.finish_stream_local(@stream_id)
              close_internal(cancelled: false)
              raise ev
            else
              @finished = true
              @client.finish_stream_local(@stream_id)
              close_internal(cancelled: false)
              raise Error.new("Flight stream closed unexpectedly without trailer")
            end
          end
        end

        def close : Nil
          close_internal(cancelled: !@finished)
        end

        private def close_internal(cancelled : Bool) : Nil
          return if @closed
          @closed = true
          if cancelled
            @client.cancel_stream(@stream_id, @receiver)
          else
            @client.finish_stream_local(@stream_id)
          end
          if cb = @on_close
            @on_close = nil
            cb.call
          end
        end
      end
    end

    # Thread-safe per-endpoint HTTP/2 multiplexed connection pool for `FlightClient`.
    #
    # Shares persistent HTTP/2 connections per `(host, port)` across up to
    # `max_streams_per_conn` concurrent RPCs (tracking `active_streams` atomically
    # per pooled connection), opening additional TCP connections only when all
    # existing connections for that endpoint are at `max_streams_per_conn` (up to
    # `max_per_endpoint`), with transparent single-retry reconnect on broken sockets
    # and idle eviction after `idle_timeout`.
    #
    # ```
    # pool = Arrow::Flight::FlightClientPool.new(max_per_endpoint: 4)
    # begin
    #   info = pool.with_client("127.0.0.1", 8815) do |client|
    #     client.get_flight_info(Arrow::Flight::FlightDescriptor.for_path(["sales"]))
    #   end
    #   stream = pool.do_get("127.0.0.1", 8815, info.endpoints[0].ticket)
    #   stream.each_batch { |b| b.release }
    # ensure
    #   pool.close
    # end
    # ```
    class FlightClientPool
      # Default maximum concurrent HTTP/2 streams multiplexed onto a single pooled connection (`64`).
      DEFAULT_MAX_STREAMS_PER_CONN = 64

      private class PooledConnection
        getter client : FlightClient
        getter active_streams : Atomic(Int32)
        property last_used : Time::Instant
        property evicted : Bool = false

        def initialize(
          @client : FlightClient,
          initial_streams : Int32 = 0,
          @last_used : Time::Instant = Time.instant,
        )
          @active_streams = Atomic(Int32).new(initial_streams)
        end
      end

      # Maximum number of pooled HTTP/2 connections maintained per `(host, port)` endpoint.
      getter max_per_endpoint : Int32
      # Maximum concurrent HTTP/2 streams multiplexed on each pooled connection.
      getter max_streams_per_conn : Int32
      # Duration after which idle pooled connections are eligible for eviction.
      getter idle_timeout : Time::Span
      # Optional shared TLS client context used when dialing new connections.
      getter tls_context : OpenSSL::SSL::Context::Client?
      # Optional bearer authentication token applied to pooled connections.
      getter auth_token : String?
      # Default custom HTTP/2 headers applied to pooled connections.
      getter headers : Hash(String, String)
      # Optional per-stream read timeout applied to pooled connections.
      getter read_timeout : Time::Span?
      # Optional socket write timeout applied to pooled connections.
      getter write_timeout : Time::Span?
      # Cooldown duration after a failed dial before retrying the same endpoint.
      getter dial_failure_backoff : Time::Span
      # Optional request compression algorithm (`"gzip"`, `"zstd"`, or `nil`).
      getter compression : String?

      @mutex = Sync::Mutex.new
      @conns = {} of String => Array(PooledConnection)
      @dial_mutexes = {} of String => Sync::Mutex
      @failed_dial_until = {} of String => Time::Instant
      @closed = Atomic(Bool).new(false)

      # Creates a `FlightClientPool` with connection, stream-multiplexing, timeout,
      # TLS, auth, and backoff settings.
      def initialize(
        @max_per_endpoint : Int32 = 8,
        @idle_timeout : Time::Span = 60.seconds,
        @tls_context : OpenSSL::SSL::Context::Client? = nil,
        @auth_token : String? = nil,
        headers : Hash(String, String) = {} of String => String,
        @read_timeout : Time::Span? = nil,
        @write_timeout : Time::Span? = nil,
        @compression : String? = nil,
        @max_streams_per_conn : Int32 = DEFAULT_MAX_STREAMS_PER_CONN,
        @dial_failure_backoff : Time::Span = Time::Span.zero,
      )
        raise ArgumentError.new("max_per_endpoint must be >= 1") if @max_per_endpoint < 1
        raise ArgumentError.new("max_streams_per_conn must be >= 1") if @max_streams_per_conn < 1
        @headers = headers.dup
        if tls_ctx = @tls_context
          FlightClient.configure_tls_alpn(tls_ctx)
        end
      end

      # Acquires a stream slot on a healthy multiplexed `FlightClient` for `(host, port)`,
      # reusing an existing pooled connection with available stream capacity or opening
      # a new connection when needed. Pair with `#checkin` when finished.
      def checkout(host : String, port : Int32) : FlightClient
        entry, _ = acquire_connection(host, port)
        entry.client
      end

      # Releases a previously checked-out stream slot on `client` back to the pool
      # (or closes `client` if unhealthy, pool is closed, or endpoint bucket is full).
      def checkin(host : String, port : Int32, client : FlightClient) : Nil
        key = endpoint_key(host, port)
        matched : PooledConnection? = nil
        to_close : FlightClient? = nil

        @mutex.synchronize do
          if list = @conns[key]?
            matched = list.find { |e| e.client.same?(client) }
          end

          unless matched
            if @closed.get || !client.healthy?
              to_close = client
            else
              list = @conns[key] ||= [] of PooledConnection
              if list.size >= @max_per_endpoint
                to_close = client
              else
                list << PooledConnection.new(client, initial_streams: 0, last_used: Time.instant)
              end
            end
          end
        end

        if entry = matched
          release_entry(key, entry)
        elsif c = to_close
          c.close
        end
      end

      # Executes `block` over a multiplexed pooled `FlightClient`. If a reused pooled
      # connection fails with an `IO::Error` (e.g. peer closed idle socket),
      # transparently reconnects once and retries the block.
      def with_client(host : String, port : Int32, &block : FlightClient -> T) : T forall T
        key = endpoint_key(host, port)
        entry, reused = acquire_connection(host, port)
        released = Atomic(Bool).new(false)
        begin
          result = yield entry.client
          release_once(key, entry, released)
          result
        rescue ex : IO::TimeoutError
          if @dial_failure_backoff > Time::Span.zero
            record_dial_failure(key)
            evict_broken_once(key, entry, released)
          elsif entry.client.healthy?
            release_once(key, entry, released)
          else
            evict_broken_once(key, entry, released)
          end
          raise ex
        rescue ex : IO::Error | OpenSSL::SSL::Error
          evict_broken_once(key, entry, released)
          if reused && !@closed.get
            fresh = dial_and_register(host, port)
            fresh_rel = Atomic(Bool).new(false)
            begin
              result = yield fresh.client
              release_once(key, fresh, fresh_rel)
              return result
            rescue retry_ex : IO::TimeoutError
              if fresh.client.healthy?
                release_once(key, fresh, fresh_rel)
              else
                evict_broken_once(key, fresh, fresh_rel)
              end
              raise retry_ex
            rescue retry_ex : IO::Error | OpenSSL::SSL::Error
              evict_broken_once(key, fresh, fresh_rel)
              raise retry_ex
            rescue retry_ex
              if fresh.client.healthy?
                release_once(key, fresh, fresh_rel)
              else
                evict_broken_once(key, fresh, fresh_rel)
              end
              raise retry_ex
            end
          end
          raise ex
        rescue ex
          if !entry.client.healthy?
            evict_broken_once(key, entry, released)
            if reused && !@closed.get
              fresh = dial_and_register(host, port)
              fresh_rel = Atomic(Bool).new(false)
              begin
                result = yield fresh.client
                release_once(key, fresh, fresh_rel)
                return result
              rescue retry_ex : IO::TimeoutError
                if fresh.client.healthy?
                  release_once(key, fresh, fresh_rel)
                else
                  evict_broken_once(key, fresh, fresh_rel)
                end
                raise retry_ex
              rescue retry_ex : IO::Error | OpenSSL::SSL::Error
                evict_broken_once(key, fresh, fresh_rel)
                raise retry_ex
              rescue retry_ex
                if fresh.client.healthy?
                  release_once(key, fresh, fresh_rel)
                else
                  evict_broken_once(key, fresh, fresh_rel)
                end
                raise retry_ex
              end
            end
          else
            release_once(key, entry, released)
          end
          raise ex
        end
      end

      # Opens a streaming `do_get` multiplexed over a shared pooled HTTP/2 client
      # and atomically decrements `active_streams` when the returned `Arrow::BatchStream`
      # finishes or closes. Transparently reconnects once on a broken reused socket.
      def do_get_stream(
        host : String,
        port : Int32,
        ticket : Ticket,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        headers : Hash(String, String)? = nil,
      ) : Arrow::BatchStream
        do_get(host, port, ticket, pool, headers: headers)
      end

      # Executes `DoGet` for `ticket` and returns an incremental `Arrow::BatchStream`.
      def do_get(
        host : String,
        port : Int32,
        ticket : Ticket,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        headers : Hash(String, String)? = nil,
      ) : Arrow::BatchStream
        key = endpoint_key(host, port)
        entry, reused = acquire_connection(host, port)
        released = Atomic(Bool).new(false)
        return_cb = -> do
          release_once(key, entry, released)
          nil
        end

        begin
          entry.client.do_get(ticket, pool, headers: headers, on_close: return_cb)
        rescue ex : IO::TimeoutError
          if @dial_failure_backoff > Time::Span.zero
            record_dial_failure(key)
            evict_broken_once(key, entry, released)
          elsif entry.client.healthy?
            release_once(key, entry, released)
          else
            evict_broken_once(key, entry, released)
          end
          raise ex
        rescue ex : IO::Error | OpenSSL::SSL::Error
          evict_broken_once(key, entry, released)
          if reused && !@closed.get
            return retry_do_get_fresh(host, port, key, ticket, pool, headers)
          end
          raise ex
        rescue ex
          if !entry.client.healthy?
            evict_broken_once(key, entry, released)
            if reused && !@closed.get
              return retry_do_get_fresh(host, port, key, ticket, pool, headers)
            end
          else
            release_once(key, entry, released)
          end
          raise ex
        end
      end

      # Evicts all idle (`active_streams == 0`) connections that have exceeded
      # `idle_timeout` and any unhealthy connections across all endpoints.
      def evict_idle : Int32
        evicted = [] of FlightClient
        @mutex.synchronize do
          now = Time.instant
          @conns.each_value do |list|
            list.reject! do |entry|
              if !entry.client.healthy? || (entry.active_streams.get <= 0 && (now - entry.last_used) >= @idle_timeout)
                entry.evicted = true
                evicted << entry.client
                true
              else
                false
              end
            end
          end
          @conns.reject! { |_, list| list.empty? }
        end
        evicted.each(&.close)
        evicted.size
      end

      # Number of healthy pooled connections currently idle (`active_streams == 0`).
      def idle_count(host : String? = nil, port : Int32? = nil) : Int32
        @mutex.synchronize do
          if host && port
            list = @conns[endpoint_key(host, port)]?
            list ? list.count { |e| e.client.healthy? && e.active_streams.get == 0 } : 0
          else
            @conns.values.sum { |list| list.count { |e| e.client.healthy? && e.active_streams.get == 0 } }
          end
        end
      end

      # Total number of healthy pooled TCP/HTTP2 connections (active + idle).
      def connection_count(host : String? = nil, port : Int32? = nil) : Int32
        @mutex.synchronize do
          if host && port
            list = @conns[endpoint_key(host, port)]?
            list ? list.count { |e| e.client.healthy? } : 0
          else
            @conns.values.sum { |list| list.count { |e| e.client.healthy? } }
          end
        end
      end

      # Total number of currently in-flight multiplexed RPC streams across pooled connections.
      def active_stream_count(host : String? = nil, port : Int32? = nil) : Int32
        @mutex.synchronize do
          if host && port
            list = @conns[endpoint_key(host, port)]?
            list ? list.sum { |e| Math.max(0, e.active_streams.get) } : 0
          else
            @conns.values.sum { |list| list.sum { |e| Math.max(0, e.active_streams.get) } }
          end
        end
      end

      # Closes all pooled `FlightClient` connections and prevents future checkouts.
      def close : Nil
        return if @closed.swap(true)
        all = [] of FlightClient
        @mutex.synchronize do
          @conns.each_value do |list|
            list.each do |entry|
              entry.evicted = true
              all << entry.client
            end
          end
          @conns.clear
        end
        all.each(&.close)
      end

      private def endpoint_key(host : String, port : Int32) : String
        "#{host}:#{port}"
      end

      private def retry_do_get_fresh(
        host : String,
        port : Int32,
        key : String,
        ticket : Ticket,
        pool : Arrow::MemoryPool,
        headers : Hash(String, String)?,
      ) : Arrow::BatchStream
        fresh = dial_and_register(host, port)
        fresh_rel = Atomic(Bool).new(false)
        fresh_cb = -> do
          release_once(key, fresh, fresh_rel)
          nil
        end
        begin
          fresh.client.do_get(ticket, pool, headers: headers, on_close: fresh_cb)
        rescue retry_ex : IO::TimeoutError
          if fresh.client.healthy?
            release_once(key, fresh, fresh_rel)
          else
            evict_broken_once(key, fresh, fresh_rel)
          end
          raise retry_ex
        rescue retry_ex : IO::Error | OpenSSL::SSL::Error
          evict_broken_once(key, fresh, fresh_rel)
          raise retry_ex
        rescue retry_ex
          if fresh.client.healthy?
            release_once(key, fresh, fresh_rel)
          else
            evict_broken_once(key, fresh, fresh_rel)
          end
          raise retry_ex
        end
      end

      private def acquire_connection(host : String, port : Int32) : {PooledConnection, Bool}
        raise Error.new("FlightClientPool is closed") if @closed.get
        key = endpoint_key(host, port)
        stale = [] of FlightClient

        # Fast path: pick a healthy connection with available stream capacity.
        found, dial_mtx = @mutex.synchronize do
          picked = pick_available_locked(key, stale)
          if picked
            {picked, nil}
          else
            {nil, @dial_mutexes[key] ||= Sync::Mutex.new}
          end
        end

        stale.each(&.close) unless stale.empty?
        return {found, true} if found

        # Single-flight per-endpoint dial: avoids opening N TCP sockets when N
        # concurrent fibers hit a cold endpoint simultaneously.
        dial_mtx.not_nil!.synchronize do
          raise Error.new("FlightClientPool is closed") if @closed.get
          stale2 = [] of FlightClient
          rechecked = @mutex.synchronize { pick_available_locked(key, stale2) }
          stale2.each(&.close) unless stale2.empty?
          return {rechecked, true} if rechecked

          {dial_and_register_locked_dial(host, port, key), false}
        end
      end

      private def dial_and_register(host : String, port : Int32) : PooledConnection
        key = endpoint_key(host, port)
        dial_mtx = @mutex.synchronize { @dial_mutexes[key] ||= Sync::Mutex.new }
        dial_mtx.synchronize do
          raise Error.new("FlightClientPool is closed") if @closed.get
          stale = [] of FlightClient
          rechecked = @mutex.synchronize { pick_available_locked(key, stale) }
          stale.each(&.close) unless stale.empty?
          return rechecked if rechecked

          dial_and_register_locked_dial(host, port, key)
        end
      end

      private def record_dial_failure(key : String) : Nil
        return unless @dial_failure_backoff > Time::Span.zero
        @mutex.synchronize do
          @failed_dial_until[key] = Time.instant + @dial_failure_backoff
        end
      end

      private def check_dial_backoff!(key : String) : Nil
        return unless @dial_failure_backoff > Time::Span.zero
        blocked = @mutex.synchronize do
          if until_t = @failed_dial_until[key]?
            if Time.instant < until_t
              true
            else
              @failed_dial_until.delete(key)
              false
            end
          else
            false
          end
        end
        raise IO::Error.new("Flight endpoint #{key} in dial-failure backoff") if blocked
      end

      private def dial_and_register_locked_dial(host : String, port : Int32, key : String) : PooledConnection
        check_dial_backoff!(key)
        client = begin
          connect_new(host, port)
        rescue ex
          record_dial_failure(key)
          raise ex
        end
        if @dial_failure_backoff > Time::Span.zero
          @mutex.synchronize { @failed_dial_until.delete(key) }
        end
        entry = PooledConnection.new(client, initial_streams: 1, last_used: Time.instant)
        should_close = false
        fallback : PooledConnection? = nil
        stale = [] of FlightClient

        @mutex.synchronize do
          if @closed.get
            entry.evicted = true
            should_close = true
          else
            list = @conns[key] ||= [] of PooledConnection
            if list.size >= @max_per_endpoint
              fallback = pick_available_locked(key, stale)
              if fallback
                entry.evicted = true
                should_close = true
              else
                list << entry
              end
            else
              list << entry
            end
          end
        end

        stale.each(&.close) unless stale.empty?

        if should_close
          client.close
          return fallback if fallback
          raise Error.new("FlightClientPool is closed")
        end

        entry
      end

      # Must be called with `@mutex` held. Selects the least-loaded healthy
      # connection below `max_streams_per_conn` (or any least-loaded healthy
      # connection when already at `max_per_endpoint`), atomically incrementing
      # its `active_streams` counter.
      private def pick_available_locked(key : String, stale : Array(FlightClient)) : PooledConnection?
        list = @conns[key]?
        return nil unless list

        now = Time.instant
        list.reject! do |entry|
          if !entry.client.healthy? || (entry.active_streams.get <= 0 && (now - entry.last_used) >= @idle_timeout)
            entry.evicted = true
            stale << entry.client
            true
          else
            false
          end
        end

        if list.empty?
          @conns.delete(key)
          return nil
        end

        best : PooledConnection? = nil
        best_load = Int32::MAX
        list.each do |entry|
          load = entry.active_streams.get
          if load < best_load
            best = entry
            best_load = load
          end
        end

        if chosen = best
          if best_load < @max_streams_per_conn || list.size >= @max_per_endpoint
            chosen.active_streams.add(1)
            chosen.last_used = now
            return chosen
          end
        end

        nil
      end

      private def release_once(key : String, entry : PooledConnection, released : Atomic(Bool)) : Nil
        return if released.swap(true)
        release_entry(key, entry)
      end

      private def evict_broken_once(key : String, entry : PooledConnection, released : Atomic(Bool)) : Nil
        already_released = released.swap(true)
        unless already_released
          decrement_active_streams(entry)
        end
        should_close = false
        @mutex.synchronize do
          unless entry.evicted
            entry.evicted = true
            should_close = true
          end
          if list = @conns[key]?
            list.reject! { |e| e.same?(entry) }
            @conns.delete(key) if list.empty?
          end
        end
        entry.client.close if should_close
      end

      private def release_entry(key : String, entry : PooledConnection) : Nil
        decrement_active_streams(entry)
        should_close = false
        @mutex.synchronize do
          entry.last_used = Time.instant
          if @closed.get || !entry.client.healthy?
            unless entry.evicted
              entry.evicted = true
              should_close = true
            end
            if list = @conns[key]?
              list.reject! { |e| e.same?(entry) }
              @conns.delete(key) if list.empty?
            end
          end
        end
        entry.client.close if should_close
      end

      private def decrement_active_streams(entry : PooledConnection) : Nil
        loop do
          cur = entry.active_streams.get
          return if cur <= 0
          _, ok = entry.active_streams.compare_and_set(cur, cur - 1)
          return if ok
        end
      end

      private def connect_new(host : String, port : Int32) : FlightClient
        FlightClient.connect(
          host,
          port,
          tls_context: @tls_context,
          auth_token: @auth_token,
          headers: @headers,
          read_timeout: @read_timeout,
          write_timeout: @write_timeout,
          compression: @compression,
          configure_alpn: false,
        )
      end
    end
  end
end
