require "openssl"
require "sync"
require "./authenticator"
require "./flight_stream"
require "./frame_guard"
require "./inbound_stream"
require "./service"
require "./socket_sender"
require "./tls_transport"

module Arrow
  module Flight
    # Multi-fiber concurrent HTTP/2 (h2c & h2/TLS/mTLS) gRPC Arrow Flight server
    # with RFC 7540 connection & per-stream flow control, SETTINGS enforcement,
    # zstd/gzip compression, bounded message sizes, timeouts, and auth interceptors.
    #
    # ```
    # server = Arrow::Flight::FlightServer.new(my_service, host: "127.0.0.1", port: 8815)
    # server.start
    # puts "Listening on #{server.uri}"
    # ```
    #
    # Connections of peers that disappeared or stopped responding are closed: see
    # `#handshake_timeout`, `#request_timeout`, `#idle_timeout` and `#keepalive_interval`. None
    # of these limit how long a query may run or how slowly a client may consume its results.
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

      # Replaces the TLS context, e.g. because its certificate is about to expire. Connections made
      # from now on use `context`; open ones are not affected.
      #
      # ```
      # server.tls_context = new_context
      # ```
      def tls_context=(context : OpenSSL::SSL::Context::Server) : OpenSSL::SSL::Context::Server
        raise ArgumentError.new("The server was created without TLS") unless @tls_context
        context.alpn_protocol = "h2"
        @tls_context = context
      end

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
      # Bound on the received message bytes held in memory per connection.
      getter max_connection_bytes : Int64
      # Size above which outgoing record batches are split into several messages (`nil`: never).
      getter max_batch_bytes : Int32?
      # How the batches of responses are encoded: body compression, and whether and how
      # dictionaries are sent. Handlers can override it with `RequestContext#ipc_options`.
      getter ipc_options : Arrow::IPC::WriteOptions
      # Maximum number of simultaneous connections (`nil`: unlimited); further ones are closed right
      # away. Each keeps up to 0.5 MB of buffers.
      getter max_connections : Int32?
      # Maximum size of an upload that `FlightService#do_put` gets as a whole (`nil`: unlimited).
      # Does not apply to services that override `FlightService#do_put_stream`.
      getter max_put_bytes : Int64?
      # Optional limit on how long a client may send nothing while a request is incomplete.
      getter read_timeout : Time::Span?
      # Optional limit on how long a client may block the server from sending.
      getter write_timeout : Time::Span?
      # Time after which a connection without RPCs is closed (`nil`: never).
      getter idle_timeout : Time::Span?
      # Time a client has to complete the TLS and HTTP/2 handshakes (`nil`: unlimited).
      getter handshake_timeout : Time::Span?
      # Time a client has to send the request message of an RPC (`nil`: unlimited). Uploads
      # (`DoPut`, `DoExchange`) are not limited.
      getter request_timeout : Time::Span?
      # Time without any traffic from a client after which it is asked for a sign of life with an
      # HTTP/2 PING (`nil`: never).
      getter keepalive_interval : Time::Span?
      # Time a client has to answer that PING before its connection is closed.
      getter keepalive_timeout : Time::Span
      # Handles `Handshake`s and checks the credentials of every other RPC, if set.
      getter authenticator : BasicAuthenticator?
      # Optional response compression algorithm (`"gzip"`, `"zstd"`, or `nil`).
      getter compression : String?

      # Time a started HTTP/2 frame may stall before the connection is closed.
      private FRAME_STALL_TIMEOUT = 60.seconds
      # Time a client has to close a connection that the server has announced to close.
      private SHUTDOWN_LINGER = 1.second
      private SHUTDOWN_PING   = "shutdown"
      # TCP keepalive: detects hosts that disappeared, in about two minutes.
      private TCP_KEEPALIVE_IDLE     = 60
      private TCP_KEEPALIVE_INTERVAL = 15
      private TCP_KEEPALIVE_COUNT    =  4

      # Default of `#max_connections`.
      DEFAULT_MAX_CONNECTIONS = 2048
      # Default of `#max_put_bytes`.
      DEFAULT_MAX_PUT_BYTES = 1_i64 << 30

      @server : TCPServer
      @running = Atomic(Bool).new(false)
      # The server is about to stop: connections close as soon as their RPCs have ended.
      @draining = Atomic(Bool).new(false)
      # Number of RPCs whose handler has not returned.
      @handlers = Atomic(Int32).new(0)
      @exec_ctx : Fiber::ExecutionContext
      @auth_handler : Proc(Hash(String, String), Bool)?
      @auth_context_handler : Proc(Hash(String, String), AuthContext?)?
      @connections_mutex = Sync::Mutex.new
      @connections = Set(Connection).new
      @total_connections = Atomic(Int64).new(0_i64)

      # Returns the cumulative number of TCP connections accepted by this server.
      def total_connections : Int64
        @total_connections.get
      end

      # Returns the number of currently open connections.
      def connection_count : Int32
        @connections_mutex.synchronize { @connections.size }
      end

      # Binds a new `FlightServer` on `host:port` dispatching to `service`.
      # Call `#start` to begin accepting HTTP/2 gRPC connections.
      #
      # `max_message_bytes` and `max_decompressed_bytes` default to 512 MiB, or to the limit of
      # `pool` if that is lower: larger batches could not be decoded anyway.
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
        max_message_bytes : Int32? = nil,
        max_decompressed_bytes : Int32? = nil,
        @read_timeout : Time::Span? = nil,
        @write_timeout : Time::Span? = nil,
        @idle_timeout : Time::Span? = 30.minutes,
        @compression : String? = nil,
        @authenticator : BasicAuthenticator? = nil,
        max_connection_bytes : Int64 = H2Grpc::DEFAULT_MAX_CONNECTION_BYTES,
        @max_batch_bytes : Int32? = H2Grpc::DEFAULT_MAX_BATCH_BYTES,
        @ipc_options : Arrow::IPC::WriteOptions = Arrow::IPC::WriteOptions.new,
        @max_connections : Int32? = DEFAULT_MAX_CONNECTIONS,
        @handshake_timeout : Time::Span? = 20.seconds,
        @request_timeout : Time::Span? = 60.seconds,
        @keepalive_interval : Time::Span? = 5.minutes,
        @keepalive_timeout : Time::Span = 5.minutes,
        @max_put_bytes : Int64? = DEFAULT_MAX_PUT_BYTES,
      )
        @max_frame_size = @max_frame_size.clamp(H2Grpc::MIN_MAX_FRAME_SIZE, H2Grpc::MAX_MAX_FRAME_SIZE)
        @max_message_bytes = max_message_bytes || FlightServer.default_limit(H2Grpc::DEFAULT_MAX_MESSAGE_BYTES, @pool)
        @max_decompressed_bytes = max_decompressed_bytes || FlightServer.default_limit(H2Grpc::DEFAULT_MAX_DECOMPRESSED_BYTES, @pool)
        # A single message of the permitted size must fit
        @max_connection_bytes = Math.max(max_connection_bytes, Math.max(@max_message_bytes, @max_decompressed_bytes).to_i64)
        if ctx = @tls_context
          ctx.alpn_protocol = "h2"
        end
        @server = TCPServer.new(@host, port)
        @port = @server.local_address.port
      end

      # :nodoc:
      def self.default_limit(default : Int32, pool : Arrow::MemoryPool) : Int32
        limit = pool.limit_bytes
        limit ? limit.clamp(1_i64, default.to_i64).to_i32 : default
      end

      # Returns the server's `grpc://` or `grpc+tls://` URI.
      def uri : String
        scheme = @tls_context ? "grpc+tls" : "grpc"
        host = @host.includes?(':') ? "[#{@host}]" : @host
        "#{scheme}://#{host}:#{@port}"
      end

      # Starts accepting client connections in a background fiber.
      def start : Nil
        return if @running.swap(true)
        @exec_ctx.spawn { enforce_timeouts }
        @exec_ctx.spawn do
          while @running.get
            begin
              client = @server.accept?
              break unless client
              spawn_connection(client)
            rescue IO::Error
              # A client that gave up in the backlog or a lack of file descriptors must not
              # end the server; the pause avoids spinning on the latter
              break if @server.closed?
              sleep 10.milliseconds
            end
          end
        end
      end

      private def spawn_connection(socket : TCPSocket) : Nil
        connection = Connection.new(self, socket)
        accepted = @connections_mutex.synchronize do
          limit = @max_connections
          next false if limit && @connections.size >= limit
          @connections.add(connection)
          true
        end
        unless accepted
          socket.close
          return
        end
        @total_connections.add(1_i64)
        @exec_ctx.spawn { connection.run }
      end

      # Stops accepting new connections and closes all active client sockets.
      #
      # Running RPCs are cancelled but not waited for: their handlers may still hold record batches
      # for a moment after this returns. See the overload with `drain_timeout` to wait for them.
      def stop : Nil
        @server.close rescue nil
        return unless @running.swap(false)
        connections = @connections_mutex.synchronize do
          list = @connections.to_a
          @connections.clear
          list
        end
        connections.each(&.abort)
      end

      # Stops accepting connections and RPCs, waits up to `drain_timeout` for the running RPCs, and
      # then stops. Clients are told to continue on another connection, and which of their RPCs were
      # not executed.
      #
      # RPCs still running after `drain_timeout` are cancelled, and get another second to notice.
      # Returns whether no handler is running any more, so that what the service uses can be released.
      #
      # ```
      # server.stop(drain_timeout: 30.seconds)
      # ```
      def stop(*, drain_timeout : Time::Span) : Bool
        deadline = Time.instant + drain_timeout
        @draining.set(true)
        @server.close rescue nil
        while @running.get && Time.instant < deadline
          connections = @connections_mutex.synchronize { @connections.to_a }
          break if @handlers.get == 0 && connections.none?(&.established?)
          connections.each(&.begin_shutdown)
          sleep 5.milliseconds
        end
        stop
        deadline = Time.instant + SHUTDOWN_LINGER
        until @handlers.get == 0 || Time.instant >= deadline
          sleep 5.milliseconds
        end
        @handlers.get == 0
      end

      protected def running? : Bool
        @running.get
      end

      protected def draining? : Bool
        @draining.get
      end

      protected def handler_started : Nil
        @handlers.add(1)
      end

      protected def handler_finished : Nil
        @handlers.sub(1)
      end

      protected def spawn_fiber(&block : ->) : Nil
        @exec_ctx.spawn(&block)
      end

      protected def forget(connection : Connection) : Nil
        @connections_mutex.synchronize { @connections.delete(connection) }
      end

      # Applies the time limits of all connections.
      private def enforce_timeouts : Nil
        limits = [
          @handshake_timeout, @request_timeout, @idle_timeout, @keepalive_interval, @keepalive_timeout, @read_timeout,
        ].compact
        tick = (limits.min? || 1.second) / 4
        tick = tick.clamp(5.milliseconds, 1.second)
        while @running.get
          sleep tick
          connections = @connections_mutex.synchronize { @connections.to_a }
          connections.each(&.enforce_timeouts)
        end
      end

      # :nodoc:
      DEFAULT_RESP_HEADERS_BYTES = H2Grpc::Hpack.encode_headers([
        {":status", "200"},
        {"content-type", "application/grpc"},
        {"grpc-accept-encoding", "identity, gzip, zstd"},
      ])
      # Upper bound on RPC handlers per connection, as a multiple of `max_concurrent_streams`.
      # Handlers of reset streams linger until they notice cancellation; without a bound a
      # rapid-reset client could start unlimited work.
      private MAX_HANDLER_FACTOR = 2

      # :nodoc:
      ERROR_RESP_HEADERS_BYTES = H2Grpc::Hpack.encode_headers([
        {":status", "200"},
        {"content-type", "application/grpc"},
      ])
      # :nodoc:
      OK_TRAILERS_BYTES = H2Grpc::Hpack.encode_headers([
        {"grpc-status", "0"},
      ])

      protected def negotiate_compression(headers : Hash(String, String)) : String?
        pref = @compression
        return nil unless pref
        accept = headers["grpc-accept-encoding"]?
        return pref if accept.nil?
        accepted = accept.split(',').map(&.strip)
        accepted.includes?(pref) ? pref : nil
      end

      protected def authenticate(headers : Hash(String, String)) : {Bool, AuthContext?}
        auth_ctx : AuthContext? = nil
        if authenticator = @authenticator
          auth_ctx = authenticator.authenticate(headers)
          return {false, nil} unless auth_ctx
        end
        if ctx_handler = @auth_context_handler
          auth_ctx = ctx_handler.call(headers)
          return {false, nil} unless auth_ctx
        end
        if handler = @auth_handler
          return {false, nil} unless handler.call(headers)
        end
        {true, auth_ctx}
      end

      # Exchanges credentials for a bearer token. They come either in an `authorization: Basic`
      # header, answered by an `authorization: Bearer` header, or as a `BasicAuth` payload,
      # answered by a payload that the client then sends as `auth-token-bin`.
      protected def handshake(stream : HandshakeStream, context : RequestContext) : Nil
        unless authenticator = @authenticator
          @service.handshake(stream)
          return
        end

        scheme, _, encoded = (context.headers["authorization"]? || "").partition(' ')
        if scheme.downcase == "basic"
          user, password = BasicAuthenticator.decode_basic(encoded) || {"", ""}
          token = login(authenticator, user, password)
          context.response_headers["authorization"] = "Bearer #{token}"
          stream.write(token.to_slice)
          return
        end

        request = stream.read || raise RpcError.new(PATH_HANDSHAKE, 16, "Missing credentials")
        credentials = begin
          BasicAuth.from_proto(request.payload)
        rescue ex : Error
          raise RpcError.new(PATH_HANDSHAKE, 16, "Malformed credentials: #{ex.message}")
        end
        stream.write(login(authenticator, credentials.username, credentials.password).to_slice)
      end

      private def login(authenticator : BasicAuthenticator, user : String, password : String) : String
        authenticator.login(user, password) || raise RpcError.new(PATH_HANDSHAKE, 16, "Invalid user name or password")
      end

      # RPCs whose handler runs while the client is still sending. The others start once their
      # single request message is complete.
      protected def self.streaming_request?(path : String) : Bool
        path == PATH_DO_PUT || path == PATH_DO_EXCHANGE || path == PATH_HANDSHAKE
      end

      # Parses a `grpc-timeout` header (e.g. `"250m"`).
      protected def self.parse_grpc_timeout(value : String?) : Time::Span?
        return nil if value.nil? || !(2 <= value.bytesize <= 9)
        amount = value[0...-1].to_i64?(whitespace: false, underscore: false)
        return nil if amount.nil? || amount < 0
        span = case value[-1]
               when 'H' then amount.hours
               when 'M' then amount.minutes
               when 'S' then amount.seconds
               when 'm' then amount.milliseconds
               when 'u' then amount.microseconds
               when 'n' then amount.nanoseconds
               end
        span.try { |s| Math.min(s, 3650.days) }
      end

      protected def self.grpc_status_for(ex : Exception) : String
        case ex
        when TimeoutError                 then "4" # DEADLINE_EXCEEDED
        when CancelledError               then "1" # CANCELLED
        when RpcError                     then ex.code.to_s
        when UnsupportedError             then "12" # UNIMPLEMENTED
        when MemoryLimitError             then "8"  # RESOURCE_EXHAUSTED
        when H2Grpc::MessageTooLargeError then "8"
        when ArgumentError                then "3"  # INVALID_ARGUMENT
        else                                   "13" # INTERNAL
        end
      end

      # What the client is told. Clients add the RPC and status of an `RpcError` themselves.
      protected def self.grpc_message_for(ex : Exception) : String
        ex.is_a?(RpcError) ? ex.details : ex.message || ex.class.name
      end

      # State of one RPC, shared by the connection's reading fiber and the RPC's handler fiber.
      private class Call
        getter stream_id : UInt32
        getter path : String
        getter headers : Hash(String, String)
        getter inbound : H2Grpc::InboundStream
        getter cancellation : CancellationToken
        getter started_at : Time::Instant = Time.instant
        getter deadline : Time::Instant?
        # The handler fiber has been spawned.
        property? running = false
        # The client has sent END_STREAM.
        property? half_closed = false

        def initialize(@stream_id, @path, @headers, @inbound)
          timeout = FlightServer.parse_grpc_timeout(@headers["grpc-timeout"]?)
          @deadline = timeout.try { |span| @started_at + span }
          @cancellation = CancellationToken.new(timeout)
        end

        def streaming? : Bool
          FlightServer.streaming_request?(@path)
        end

        # Ends the RPC on behalf of the client or the server.
        def abort(error : Exception) : Nil
          @cancellation.cancel(error.message || "Cancelled")
          @inbound.cancel_and_drain(error)
        end
      end

      # Receiving half of `DoPut` and `DoExchange` on a server.
      private class ServerDataReader < FlightDataReader
        def initialize(@call : Call, pool : Arrow::MemoryPool, @max_collected_bytes : Int64?)
          super(pool, nil, @call.inbound)
        end

        def close : Nil
          release_dictionaries
        end

        protected def next_message : H2Grpc::PooledMessage?
          FlightServer.next_request(@call)
        end
      end

      # Takes the next request message of `call`, returning `nil` at the end of the request.
      protected def self.next_request(call : Call) : H2Grpc::PooledMessage?
        case event = call.inbound.receive?
        when H2Grpc::PooledMessage then event
        when Exception
          call.cancellation.check!
          raise event
        end
      end

      # One client connection.
      private class Connection
        @writer : H2Grpc::ConnectionWriter?
        @tls : TlsTransport?
        @sender : SocketSender?
        @mutex = Sync::Mutex.new
        # RPCs whose handler has not finished or whose request is incomplete.
        @calls = {} of UInt32 => Call
        @last_stream_id = 0_u32
        # New RPCs are refused: the connection is about to close.
        @draining = false
        # The client has been told that the connection is about to close.
        @retiring = false
        @shutdown_acknowledged = false
        @established = false
        @activity = H2Grpc::ConnectionActivity.new
        @accepted_at : Time::Instant = Time.instant
        @idle_since : Time::Instant = Time.instant
        @ping_sent_at : Time::Instant? = nil
        @peer : String?
        @peer_certificate : OpenSSL::X509::Certificate?

        def initialize(@server : FlightServer, @socket : TCPSocket)
        end

        # Closes the socket, which ends `#run`.
        def abort : Nil
          @sender.try(&.close)
          @socket.close rescue nil
        end

        def run : Nil
          transport = open_transport
          return unless transport
          io, sending = transport
          writer = H2Grpc::ConnectionWriter.new(sending, write_timeout: @server.write_timeout)
          writer.on_broken = -> { abort; nil }
          @writer = writer

          # Read and validate HTTP/2 client connection preface (stack-allocated)
          preface = uninitialized UInt8[24]
          io.read_fully(preface.to_slice)
          return unless preface.to_slice == H2Grpc::PREFACE

          # Send server SETTINGS + initial connection-level WINDOW_UPDATE on stream 0
          writer.write_server_preface(
            initial_window: @server.initial_window,
            max_concurrent_streams: @server.max_concurrent_streams,
            max_frame_size: @server.max_frame_size
          )
          @activity.touch
          @mutex.synchronize do
            @idle_since = Time.instant
            @established = true
          end
          read_frames(io, writer)
        rescue IO::Error | OpenSSL::SSL::Error
          # Client disconnected
        rescue ex
          @writer.try(&.goaway_and_drain(@last_stream_id, H2Grpc.goaway_code(ex)))
        ensure
          @writer.try(&.close)
          calls = @mutex.synchronize do
            @draining = true
            list = @calls.values
            # Calls with a handler are removed by it
            @calls.reject! { |_, call| !call.running? }
            list
          end
          calls.each(&.abort(CancelledError.new("Connection closed")))
          @tls.try { |s| s.close rescue nil }
          abort
          @server.forget(self)
        end

        # Prepares the socket and performs the TLS handshake. Returns what to read from and what to
        # write to.
        private def open_transport : {IO, IO}?
          return nil unless @server.running? # stopped after the socket was accepted
          # Fails if the peer has already reset the connection
          @socket.tcp_nodelay = true
          @socket.keepalive = true
          @socket.tcp_keepalive_idle = TCP_KEEPALIVE_IDLE
          @socket.tcp_keepalive_interval = TCP_KEEPALIVE_INTERVAL
          @socket.tcp_keepalive_count = TCP_KEEPALIVE_COUNT
          @peer = @socket.remote_address.to_s
          @socket.write_timeout = @server.write_timeout

          if tls_ctx = @server.tls_context
            tls = TlsTransport.accept(@socket, tls_ctx)
            @tls = tls
            @sender = tls.sender
            @peer_certificate = tls.peer_certificate
            {tls.as(IO), tls.as(IO)}
          else
            @socket.buffer_size = 262_144
            @sender = sender = SocketSender.new(@socket)
            {@socket.as(IO), SendBuffer.new(sender).as(IO)}
          end
        end

        # Applies the server's time limits. Runs on the server's timer fiber: must not block.
        def enforce_timeouts : Nil
          now = Time.instant
          established, idle_since, calls = @mutex.synchronize do
            {@established, @calls.empty? && !@draining ? @idle_since : nil, @calls.empty? ? nil : @calls.values}
          end

          unless established
            limit = @server.handshake_timeout
            abort if limit && now - @accepted_at >= limit
            return
          end

          silence = @activity.silence
          return abort if @activity.reading_frame? && silence >= (@server.read_timeout || FRAME_STALL_TIMEOUT)

          calls.try &.each { |call| enforce_call_timeouts(call, now, silence) }

          if idle_since
            limit = @server.idle_timeout || @server.read_timeout
            if limit && now - idle_since >= limit
              begin_shutdown
              return
            end
          end

          return unless interval = @server.keepalive_interval
          if at = @ping_sent_at
            waited = now - at
            if silence < waited
              @ping_sent_at = nil
            elsif waited >= @server.keepalive_timeout
              abort
            end
          elsif silence >= interval
            @ping_sent_at = now
            @writer.try(&.enqueue_ping("keepaliv".to_slice)) rescue nil
          end
        end

        private def enforce_call_timeouts(call : Call, now : Time::Instant, silence : Time::Span) : Nil
          if (deadline = call.deadline) && now >= deadline
            end_call(call, TimeoutError.new("Deadline exceeded"))
          elsif !call.half_closed?
            # A handshake is open to anyone, and short
            limited = !call.streaming? || call.path == PATH_HANDSHAKE
            if limited && (limit = @server.request_timeout) && now - call.started_at >= limit
              end_call(call, TimeoutError.new("Timed out waiting for the request message"))
            elsif (limit = @server.read_timeout) && silence >= limit
              end_call(call, TimeoutError.new("Timed out waiting for the request"))
            end
          end
        end

        # Makes the handler of `call` fail with `error`, or answers in its place.
        private def end_call(call : Call, error : TimeoutError) : Nil
          answer = @mutex.synchronize do
            next false if call.running? || !@calls.has_key?(call.stream_id)
            delete_call_locked(call)
            true
          end
          call.inbound.cancel_and_drain(error)
          # The handler may be waiting for the client to grant flow-control window
          @writer.try(&.expire_stream(call.stream_id)) unless answer
          if answer
            remember_ended_early(call.stream_id)
            @server.spawn_fiber { respond_with_error(call.stream_id, error) }
          end
        end

        def established? : Bool
          @mutex.synchronize { @established }
        end

        # Announces the end of a connection that is idle, or whose server is about to stop, and
        # closes it (RFC 9113 Section 6.8): the first GOAWAY asks the client to stop opening
        # streams, and those it opened before it knew are still served.
        def begin_shutdown : Nil
          writer = @writer
          return unless writer
          @mutex.synchronize do
            return if @draining || @retiring || !@established || !(@calls.empty? || @server.draining?)
            @retiring = true
          end
          @server.spawn_fiber do
            begin
              writer.goaway_and_drain(0x7FFF_FFFF_u32, H2Grpc::ERR_NO_ERROR)
              # The client has read the GOAWAY once it answers
              writer.enqueue_ping(SHUTDOWN_PING.to_slice)
              linger(writer) { @shutdown_acknowledged }
              until writer.closed? || (last_id = refuse_calls)
                sleep 20.milliseconds
              end
              writer.goaway_and_drain(last_id, H2Grpc::ERR_NO_ERROR) if last_id
              until writer.closed? || @mutex.synchronize { @calls.empty? }
                sleep 5.milliseconds
              end
              # Closing the socket with unread data would make TCP discard what was sent
              linger(writer) { false }
            rescue IO::Error | OpenSSL::SSL::Error | Error
            ensure
              abort
            end
          end
        end

        private def linger(writer : H2Grpc::ConnectionWriter, &) : Nil
          deadline = Time.instant + SHUTDOWN_LINGER
          until writer.closed? || Time.instant >= deadline || yield
            sleep 5.milliseconds
          end
        end

        # Refuses RPCs from now on if there are none, or if the server is about to stop. Returns the
        # last one's stream ID.
        private def refuse_calls : UInt32?
          @mutex.synchronize do
            next nil unless @calls.empty? || @server.draining?
            @draining = true
            @last_stream_id
          end
        end

        private def read_frames(io : IO, writer : H2Grpc::ConnectionWriter) : Nil
          hpack_decoder = H2Grpc::Hpack::Decoder.new
          budget = H2Grpc::ReceiveBudget.new(
            @server.initial_window, @server.max_connection_bytes,
            ->(bytes : UInt32) { writer.enqueue_window_update(0_u32, bytes) }
          )
          guard = H2Grpc::FrameGuard.new
          max_frame_size = @server.max_frame_size.to_i32
          pending_hdr_stream : UInt32? = nil
          pending_hdr_end_stream = false
          frame_buf = H2Grpc::BufferPool.checkout(65_536)
          hdr_buf = H2Grpc::BufferPool.checkout(1024)

          while frame = H2Grpc.read_frame_into(io, frame_buf, max_frame_size: max_frame_size, activity: @activity)
            if (expected = pending_hdr_stream) && (frame.type != H2Grpc::FRAME_CONTINUATION || frame.stream_id != expected)
              raise H2Grpc::ProtocolError.new("Expected CONTINUATION for stream #{expected}")
            end
            guard.pace(frame)

            case frame.type
            when H2Grpc::FRAME_SETTINGS
              guard.useless
              unless frame.ack?
                entries = H2Grpc.parse_settings(frame.payload)
                # The peer's SETTINGS_HEADER_TABLE_SIZE limits our encoder (which never indexes),
                # not `hpack_decoder`, whose bound is the size advertised in our own SETTINGS.
                writer.enqueue_peer_settings(entries)
              end
            when H2Grpc::FRAME_PING
              guard.useless
              H2Grpc.validate_ping(frame)
              if !frame.ack?
                writer.enqueue_ping_ack(frame.payload)
              elsif frame.payload == SHUTDOWN_PING.to_slice
                @shutdown_acknowledged = true
              end
            when H2Grpc::FRAME_GOAWAY
              # The client opens no further streams but still awaits responses to active ones.
              break if @mutex.synchronize { @calls.empty? }
            when H2Grpc::FRAME_WINDOW_UPDATE
              inc = H2Grpc.parse_window_update(frame.payload)
              guard.window_update(inc)
              writer.on_window_update(frame.stream_id, inc)
            when H2Grpc::FRAME_RST_STREAM
              H2Grpc.parse_rst_stream(frame.payload)
              writer.on_stream_reset(frame.stream_id)
              call = @mutex.synchronize do
                found = @calls[frame.stream_id]?
                delete_call_locked(found) if found && !found.running?
                found
              end
              if call
                call.abort(CancelledError.new("Client sent RST_STREAM"))
                # There is no handler to do it
                writer.finish_stream(frame.stream_id) unless call.running?
              else
                guard.useless
              end
            when H2Grpc::FRAME_HEADERS
              if frame.stream_id > @last_stream_id && frame.stream_id.odd?
                @last_stream_id = frame.stream_id
              elsif !request_trailers?(frame)
                raise H2Grpc::ProtocolError.new("Unexpected HEADERS on stream #{frame.stream_id}")
              end
              frag = H2Grpc.strip_headers_payload(frame)
              if frame.end_headers?
                on_headers(writer, budget, guard, frame.stream_id, hpack_decoder.decode(frag), frame.end_stream?)
              else
                pending_hdr_stream = frame.stream_id
                pending_hdr_end_stream = frame.end_stream?
                hdr_buf.clear
                hdr_buf.write(frag)
              end
            when H2Grpc::FRAME_CONTINUATION
              raise H2Grpc::ProtocolError.new("Unexpected CONTINUATION frame") unless pending_hdr_stream
              guard.continuation
              if hdr_buf.size + frame.payload.size > H2Grpc::MAX_HEADER_LIST_BYTES
                raise H2Grpc::ResourceLimitError.new("HTTP/2 header block exceeds #{H2Grpc::MAX_HEADER_LIST_BYTES} bytes")
              end
              hdr_buf.write(frame.payload)
              if frame.end_headers?
                headers = hpack_decoder.decode(hdr_buf.to_slice)
                end_stream = pending_hdr_end_stream
                pending_hdr_stream = nil
                pending_hdr_end_stream = false
                hdr_buf.clear
                on_headers(writer, budget, guard, frame.stream_id, headers, end_stream)
              end
            when H2Grpc::FRAME_DATA
              if frame.stream_id == 0_u32 || frame.stream_id > @last_stream_id
                raise H2Grpc::ProtocolError.new("DATA on idle stream #{frame.stream_id}")
              end
              guard.data(frame)
              if call = find_call(frame.stream_id)
                on_data(writer, call, frame)
              end
              budget.on_data_frame(frame.payload.size.to_u32)
            else
              # PRIORITY hints and unknown frames are ignored
              guard.useless
            end
          end
        ensure
          frame_buf.try { |buffer| H2Grpc::BufferPool.checkin(buffer) }
          hdr_buf.try { |buffer| H2Grpc::BufferPool.checkin(buffer) }
        end

        # IDs of RPCs that were answered before their request ended.
        @ended_early = Deque(UInt32).new

        private def recently_ended?(stream_id : UInt32) : Bool
          @mutex.synchronize { @ended_early.includes?(stream_id) }
        end

        private def remember_ended_early(stream_id : UInt32) : Nil
          @mutex.synchronize do
            @ended_early.shift? if @ended_early.size >= 256
            @ended_early << stream_id
          end
        end

        # Trailers may also follow for an RPC that has already been answered.
        private def request_trailers?(frame : H2Grpc::Frame) : Bool
          return false unless frame.end_stream?
          call = find_call(frame.stream_id)
          call ? !call.half_closed? : recently_ended?(frame.stream_id)
        end

        private def find_call(stream_id : UInt32) : Call?
          @mutex.synchronize { @calls[stream_id]? }
        end

        private def delete_call_locked(call : Call) : Nil
          @calls.delete(call.stream_id)
          @idle_since = Time.instant if @calls.empty?
        end

        private def on_headers(
          writer : H2Grpc::ConnectionWriter,
          budget : H2Grpc::ReceiveBudget,
          guard : H2Grpc::FrameGuard,
          stream_id : UInt32,
          headers : Hash(String, String),
          end_stream : Bool,
        ) : Nil
          if call = find_call(stream_id)
            # Request trailers: nothing to add to the RPC, only END_STREAM matters
            finish_request(writer, call)
            return
          end
          return if stream_id < @last_stream_id || recently_ended?(stream_id)
          path = headers[":path"]?
          unless path && valid_fields?(headers)
            guard.useless
            writer.enqueue_rst_stream(stream_id, H2Grpc::ERR_PROTOCOL_ERROR)
            return
          end

          inbound = H2Grpc::InboundStream.new(
            @server.max_message_bytes,
            @server.max_decompressed_bytes,
            initial_window: @server.initial_window,
            encoding: headers["grpc-encoding"]?,
            budget: budget,
          )
          inbound.on_window_update = ->(inc : UInt32) { writer.enqueue_window_update(stream_id, inc) }
          call = Call.new(stream_id, path, headers, inbound)

          limit = @server.max_concurrent_streams.to_u64
          refused = writer.open_stream_count.to_u64 >= limit
          # First of all, as the timer fiber may end the call at any time from now on
          writer.register_stream(stream_id)
          refused ||= @mutex.synchronize do
            next true if @draining || @calls.size.to_u64 >= limit * MAX_HANDLER_FACTOR
            @calls[stream_id] = call
            false
          end
          if refused
            writer.finish_stream(stream_id)
            # Clients that know the limit rarely exceed it
            guard.useless
            writer.enqueue_rst_stream(stream_id, H2Grpc::ERR_REFUSED_STREAM)
            return
          end

          if end_stream
            finish_request(writer, call)
          elsif call.streaming?
            spawn_handler(writer, call)
          end
        end

        # Header fields may end up in logs, or in a request to another server.
        private def valid_fields?(headers : Hash(String, String)) : Bool
          headers.all? do |name, value|
            H2Grpc.valid_header_value?(value) && H2Grpc.valid_header_name?(name.lchop(':'))
          end
        end

        private def on_data(writer : H2Grpc::ConnectionWriter, call : Call, frame : H2Grpc::Frame) : Nil
          raise H2Grpc::ProtocolError.new("DATA after END_STREAM on stream #{call.stream_id}") if call.half_closed?
          begin
            data = H2Grpc.strip_data_payload(frame)
            call.inbound.push_data_frame(frame.payload.size.to_u32, data, frame.end_stream?)
            if call.inbound.message_count > 1 && !call.streaming?
              raise RpcError.new(call.path, 13, "Expected a single request message")
            end
          rescue ex
            call.half_closed = true if frame.end_stream?
            if call.running?
              # The handler reports it
              call.inbound.fail(ex)
            else
              @mutex.synchronize { delete_call_locked(call) }
              call.inbound.cancel_and_drain
              remember_ended_early(call.stream_id) unless frame.end_stream?
              @server.spawn_fiber { respond_with_error(call.stream_id, ex, reset: !frame.end_stream?) }
            end
            return
          end
          finish_request(writer, call) if frame.end_stream?
        end

        private def finish_request(writer : H2Grpc::ConnectionWriter, call : Call) : Nil
          call.half_closed = true
          call.inbound.finish
          spawn_handler(writer, call) unless call.running?
        end

        private def spawn_handler(writer : H2Grpc::ConnectionWriter, call : Call) : Nil
          # The timer fiber may have ended the call
          alive = @mutex.synchronize do
            next false unless @calls.has_key?(call.stream_id)
            call.running = true
          end
          return unless alive
          @server.handler_started
          @server.spawn_fiber do
            begin
              Handler.new(@server, writer, call, @peer, @peer_certificate).run
            rescue IO::Error | OpenSSL::SSL::Error
              # Connection closed mid-RPC
            ensure
              if !call.half_closed? && !writer.closed?
                # Answered early: ask the client to stop sending (RFC 7540 Section 8.1)
                remember_ended_early(call.stream_id)
                writer.enqueue_rst_stream(call.stream_id, H2Grpc::ERR_NO_ERROR) rescue nil
              end
              @mutex.synchronize { delete_call_locked(call) }
              call.inbound.cancel_and_drain
              writer.finish_stream(call.stream_id)
              @server.handler_finished
            end
          end
        end

        # Answers an RPC that has no handler fiber.
        private def respond_with_error(stream_id : UInt32, error : Exception, reset : Bool = true) : Nil
          return unless writer = @writer
          begin
            writer.write_headers(stream_id, ERROR_RESP_HEADERS_BYTES, end_stream: false)
            FlightServer.send_trailers(writer, stream_id, FlightServer.grpc_status_for(error), FlightServer.grpc_message_for(error))
            writer.enqueue_rst_stream(stream_id, H2Grpc::ERR_NO_ERROR) if reset
          rescue IO::Error | OpenSSL::SSL::Error | Error
          ensure
            writer.finish_stream(stream_id)
          end
        end
      end

      # Runs one RPC against the service and sends its response.
      private class Handler
        @compression : String?
        @context : RequestContext
        @headers_sent = false

        def initialize(
          @server : FlightServer,
          @writer : H2Grpc::ConnectionWriter,
          @call : Call,
          @peer : String?,
          @peer_certificate : OpenSSL::X509::Certificate?,
        )
          @stream_id = @call.stream_id
          @service = @server.service
          @compression = @server.negotiate_compression(@call.headers)
          @context = new_context(nil)
        end

        private def new_context(auth : AuthContext?) : RequestContext
          RequestContext.new(@call.headers, auth, @call.cancellation, @peer, @peer_certificate, @server.ipc_options)
        end

        def run : Nil
          # A handshake is how clients obtain the credentials for other calls
          if @call.path != PATH_HANDSHAKE || @server.authenticator.nil?
            authorized, auth_ctx = @server.authenticate(@call.headers)
            unless authorized
              @writer.write_headers(@stream_id, ERROR_RESP_HEADERS_BYTES, end_stream: false)
              FlightServer.send_trailers(@writer, @stream_id, "16", "Unauthenticated")
              return
            end
            @context = new_context(auth_ctx) if auth_ctx
          end

          finished = RequestContext.with_current(@context) { dispatch }
          unless finished
            @call.cancellation.check!
            send_headers
            @writer.write_headers(@stream_id, OK_TRAILERS_BYTES, end_stream: true)
          end
        rescue ex
          # A stream reset by the client is closed: no trailers may follow. A handler may also
          # cancel its own token, in which case the client still needs the status.
          unless @writer.closed? || @writer.stream_reset?(@stream_id)
            begin
              send_headers
              FlightServer.send_trailers(@writer, @stream_id, status_for(ex), FlightServer.grpc_message_for(ex))
            rescue IO::Error | OpenSSL::SSL::Error | Error
            end
          end
        end

        private def status_for(ex : Exception) : String
          return "4" if ex.is_a?(CancelledError) && @call.cancellation.timed_out?
          FlightServer.grpc_status_for(ex)
        end

        private def response_headers : Bytes
          extra = @context.response_headers
          return DEFAULT_RESP_HEADERS_BYTES if @compression.nil? && extra.empty?
          fields = [
            {":status", "200"},
            {"content-type", "application/grpc"},
            {"grpc-accept-encoding", "identity, gzip, zstd"},
          ]
          if encoding = @compression
            fields << {"grpc-encoding", encoding}
          end
          extra.each do |name, value|
            name = name.downcase
            H2Grpc.check_header(name, value)
            fields << {name, value}
          rescue ex : ArgumentError
            # The error itself has to be sent without them
            extra.clear
            raise Error.new("Invalid response header: #{ex.message}")
          end
          H2Grpc::Hpack.encode_headers(fields)
        end

        private def send_headers : Nil
          return if @headers_sent
          @headers_sent = true
          @writer.write_headers(@stream_id, response_headers, end_stream: false)
        end

        private def send_message(proto : Bytes) : Nil
          if @headers_sent
            @writer.write_grpc_message(@stream_id, proto, compression: @compression)
          else
            @headers_sent = true
            @writer.write_headers_and_grpc_message(@stream_id, response_headers, proto, compression: @compression)
          end
        end

        # Sends headers, a single message and the OK status in one write.
        private def send_unary(message) : Nil
          @call.cancellation.check!
          stack_buf = uninitialized StaticArray(UInt8, 2048)
          fw = Protobuf::FastWriter.new(stack_buf.to_unsafe, 2048, false)
          begin
            message.encode_to(Protobuf::FastWriterRef.new(pointerof(fw)))
            headers = response_headers
            @headers_sent = true
            @writer.write_unary_grpc_response(@stream_id, headers, fw.to_slice, OK_TRAILERS_BYTES, compression: @compression)
          ensure
            fw.free
          end
        end

        private def with_request(& : Bytes -> T) : T forall T
          message = FlightServer.next_request(@call)
          raise RpcError.new(@call.path, 13, "Missing request message") unless message
          begin
            yield message.bytes
          ensure
            message.release
          end
        end

        private def send_all(messages) : Nil
          messages.each do |message|
            break if @call.cancellation.cancelled?
            send_message(message.to_proto)
          end
        end

        # Returns `true` if the response is complete, including its trailers.
        private def dispatch : Bool
          case @call.path
          when PATH_DO_GET
            stream = @service.do_get(with_request { |bytes| Ticket.from_proto(bytes) })
            return send_stream(stream)
          when PATH_GET_FLIGHT_INFO
            send_unary(@service.get_flight_info(with_request { |bytes| FlightDescriptor.from_proto(bytes) }))
            return true
          when PATH_GET_SCHEMA
            send_unary(@service.get_schema(with_request { |bytes| FlightDescriptor.from_proto(bytes) }))
            return true
          when PATH_POLL_FLIGHT_INFO
            send_unary(@service.poll_flight_info(with_request { |bytes| FlightDescriptor.from_proto(bytes) }))
            return true
          when PATH_DO_PUT
            with_reader do |reader|
              @service.do_put_stream(reader, PutResultWriter.new(->(bytes : Bytes) { send_message(bytes) }))
            end
          when PATH_DO_EXCHANGE
            exchange
          when PATH_DO_ACTION
            send_all(@service.do_action(with_request { |bytes| Action.from_proto(bytes) }))
          when PATH_LIST_FLIGHTS
            send_all(@service.list_flights(with_request { |bytes| Criteria.from_proto(bytes) }))
          when PATH_LIST_ACTIONS
            send_all(@service.list_actions)
          when PATH_HANDSHAKE
            handshake
          else
            raise UnsupportedError.new("Unknown Flight RPC path: #{@call.path.inspect}")
          end
          false
        end

        private def data_writer : FlightDataWriter
          FlightDataWriter.new(
            @writer, @stream_id, @server.pool, @compression, @server.max_batch_bytes,
            before_write: -> { send_headers; nil }, ipc_options: @context.ipc_options
          )
        end

        private def with_reader(& : FlightDataReader ->) : Nil
          reader = ServerDataReader.new(@call, @server.pool, @server.max_put_bytes)
          begin
            yield reader
          ensure
            reader.close
          end
        end

        private def exchange : Nil
          writer = data_writer
          begin
            with_reader { |reader| @service.do_exchange(reader, writer) }
          ensure
            writer.release_buffer
          end
        end

        private def handshake : Nil
          receive = -> do
            if message = FlightServer.next_request(@call)
              begin
                HandshakeRequest.from_proto(message.bytes)
              ensure
                message.release
              end
            end
          end
          @server.handshake(HandshakeStream.new(receive, ->(bytes : Bytes) { send_message(bytes) }), @context)
        end

        private def send_stream(stream : Arrow::BatchStream) : Bool
          writer = data_writer
          schema = stream.schema
          if stream.is_a?(CachedFlightSchemaStream) && !WireCodec.dictionaries?(schema)
            schema_hdr = stream.cached_flight_schema_header
          end
          schema_hdr = writer.prepare(schema, schema_hdr)

          if stream.is_a?(CachedFlightSchemaStream) && stream.bounded_flight_stream? &&
             !stream.is_a?(FlightChunkStream) && @writer.peer_initial_window >= 65_535
            return true if send_bounded_stream(stream, writer, schema_hdr)
          else
            headers = response_headers
            @headers_sent = true
            @writer.write_headers_and_flight_data_message(
              @stream_id, headers, schema_hdr, Bytes.empty, end_stream: false, compression: @compression
            )
          end
          writer.write_all(stream) { !@call.cancellation.cancelled? }
          false
        ensure
          writer.try(&.release_buffer)
          stream.close
        end

        # A bounded response is held in memory up to this size.
        private MAX_COALESCED_BYTES = 1024 * 1024

        # Fast path for bounded prepared statements: encode batches into pooled
        # off-GC buffers and coalesce HEADERS + schema + batch(es) + OK trailers
        # into a single flushed TCP write with zero `FlightData#to_proto` GC churn!
        #
        # Returns `false` if the stream turned out to be large: what was read of it has been
        # sent, and the rest is still to be streamed.
        private def send_bounded_stream(stream : Arrow::BatchStream, writer : FlightDataWriter, schema_hdr : Bytes) : Bool
          owned_bufs = [] of H2Grpc::NativeByteBuffer
          messages = [{schema_hdr, Bytes.empty}]
          bytes = 0_i64
          begin
            # Not `each_batch` + `break`: see `FlightDataWriter#write_all`
            while !@call.cancellation.cancelled? && (batch = stream.next_batch)
              begin
                complete = writer.encode(batch) do |encoded|
                  bytes += encoded.sum(&.body_length)
                  next false if bytes > MAX_COALESCED_BYTES
                  encoded.each do |message|
                    buffer = H2Grpc::BufferPool.checkout
                    owned_bufs << buffer
                    messages << {message.header, writer.body_of(message, buffer)}
                  end
                  true
                end
                next if complete
                send_headers
                messages.each do |header, body|
                  @writer.write_flight_data_message(@stream_id, header, body, compression: @compression)
                end
                writer.write(batch)
                return false
              ensure
                batch.release
              end
            end
            @call.cancellation.check!
            headers = response_headers
            @headers_sent = true
            @writer.write_multi_flight_data_response(
              @stream_id, headers, messages, OK_TRAILERS_BYTES, compression: @compression
            )
            true
          ensure
            owned_bufs.each { |b| H2Grpc::BufferPool.checkin(b) }
          end
        end
      end

      protected def self.send_trailers(
        writer : H2Grpc::ConnectionWriter,
        stream_id : UInt32,
        status : String,
        message : String,
      ) : Nil
        hdrs = [{"grpc-status", status}]
        hdrs << {"grpc-message", H2Grpc.encode_grpc_message_text(message)} unless message.empty?
        H2Grpc::Hpack.with_encoded_headers(hdrs) do |encoded|
          writer.write_headers(stream_id, encoded, end_stream: true)
        end
      end
    end
  end
end
