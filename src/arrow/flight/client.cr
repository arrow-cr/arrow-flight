require "base64"
require "openssl"
require "sync"
require "./call_scope"
require "./flight_stream"
require "./frame_guard"
require "./inbound_stream"
require "./protobuf"
require "./socket_sender"
require "./tls_context"
require "./tls_transport"

module Arrow
  module Flight
    # Multiplexed, streaming HTTP/2 (h2c & h2/TLS/mTLS) gRPC Arrow Flight client.
    #
    # A background connection reader fiber dispatches response frames into per-stream queues
    # bounded by RFC 7540 flow control, so `do_get` streams batches incrementally without
    # buffering entire result sets in memory.
    #
    # The client may be shared by any number of fibers. If its connection is lost or shut down
    # by the server, the next RPC opens a new one (see `reconnect`); RPCs that were running fail.
    class FlightClient
      # :nodoc:
      #
      # The server did not process the RPC, which can therefore be repeated safely.
      class RefusedError < IO::Error
      end

      # Until the server's SETTINGS (always its first frame) announce the real limit, only one
      # stream is opened: any more could be refused.
      private INITIAL_MAX_CONCURRENT_STREAMS = 1_u32
      # Highest client-initiated HTTP/2 stream ID (RFC 7540 Section 5.1.1).
      private MAX_STREAM_ID = 0x7FFF_FFFF_u32

      # Default time to establish a connection, including the TLS handshake.
      DEFAULT_CONNECT_TIMEOUT = 20.seconds
      # TCP keepalive: detects hosts that disappeared, in about two minutes.
      private TCP_KEEPALIVE_IDLE     = 60
      private TCP_KEEPALIVE_INTERVAL = 15
      private TCP_KEEPALIVE_COUNT    =  4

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
      # Optional limit on waiting for the next message of a response.
      getter read_timeout : Time::Span?
      # Optional limit on how long the server may keep the client from sending.
      getter write_timeout : Time::Span?
      # TLS context of the connection (`nil`: plaintext).
      getter tls_context : OpenSSL::SSL::Context::Client?
      # Time the server may be silent during an RPC before it is asked for a sign of life.
      getter keepalive_interval : Time::Span?
      # Time the server has to answer that.
      getter keepalive_timeout : Time::Span
      # Maximum permitted compressed gRPC message size in bytes.
      getter max_message_bytes : Int32
      # Maximum permitted decompressed gRPC message size in bytes.
      getter max_decompressed_bytes : Int32
      # Optional bound on the received message bytes held in memory for all streams together.
      # Without it only each stream is bounded, by `#initial_window` plus one message.
      #
      # NOTE: With a bound, streams that are not consumed can block the others.
      getter max_connection_bytes : Int64?
      # Size above which outgoing record batches are split into several messages (`nil`: never).
      getter max_batch_bytes : Int32?
      # How outgoing batches are encoded: body compression, and whether and how dictionaries
      # are sent.
      getter ipc_options : Arrow::IPC::WriteOptions
      # Maximum HTTP/2 frame payload size in bytes.
      getter max_frame_size : UInt32
      # Initial HTTP/2 per-stream flow-control window size in bytes.
      getter initial_window : UInt32

      @io : IO
      @raw_socket : TCPSocket?
      @sender : SocketSender?
      @scheme : String
      @writer : H2Grpc::ConnectionWriter
      @next_stream_id : UInt32 = 1_u32
      @stream_id_mutex = Sync::Mutex.new
      @streams_mutex = Sync::Mutex.new
      @streams = {} of UInt32 => H2Grpc::InboundStream
      @hpack_decoder = H2Grpc::Hpack::Decoder.new
      # The connection has ended, for whatever reason.
      @closed = Atomic(Bool).new(false)
      @transport_closed = Atomic(Bool).new(false)
      # Set once the server sent GOAWAY or stream IDs ran out: active streams may finish, but
      # new ones need a new connection.
      @draining = Atomic(Bool).new(false)
      # The server has not processed streams with higher IDs, and never will (GOAWAY).
      @last_processed_id = Atomic(UInt32).new(UInt32::MAX)
      @settings_received = Atomic(Bool).new(false)
      @slot_freed = Channel(Nil).new(1)
      @closing = Channel(Nil).new
      @authority : String
      @headers_mutex = Sync::RWLock.new
      # Headers obtained through authentication, replacing `#auth_token`.
      @credentials = {} of String => String
      @cached_req_headers = {} of String => Bytes
      @activity = H2Grpc::ConnectionActivity.new

      # Opens a replacement for a lost connection.
      @redial : Proc(FlightClient)?
      @redial_mutex = Sync::Mutex.new
      # Connection that replaced this one; it carries all new RPCs.
      @successor : FlightClient?
      # Former successors on which RPCs may still be running.
      @retired = [] of FlightClient
      @closed_by_owner = false

      # Opens a multiplexed HTTP/2 gRPC connection to an Arrow Flight server at `host:port`.
      #
      # - *read_timeout* limits the wait for each message of a response. By default a query may
      #   take as long as it needs; a server host that disappeared is detected regardless.
      # - *connect_timeout* limits establishing the connection, including the TLS handshake.
      # - *keepalive_interval* enables HTTP/2 PINGs while an RPC is running and the server is
      #   silent for that long; the connection is given up if *keepalive_timeout* then passes
      #   without a reply. gRPC servers reject intervals below five minutes unless configured
      #   otherwise.
      # - *max_message_bytes*, *max_decompressed_bytes* and *max_connection_bytes* bound what is
      #   received, *max_batch_bytes* the size of the batches sent.
      # - *ipc_options* selects how batches are sent: with LZ4 or Zstandard compressed buffers,
      #   and dictionary-encoded columns as such (the default) or as plain ones. Everything can
      #   be received regardless. *compression* on the other hand compresses whole gRPC messages.
      # - *reconnect* lets the next RPC open a new connection if this one was lost.
      # - *tls_hostname* is the name expected in the server's certificate instead of *host*, and
      #   *authority* the one sent as the HTTP/2 `:authority`, for servers behind another address.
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
        connect_timeout : Time::Span? = nil,
        keepalive_interval : Time::Span? = nil,
        keepalive_timeout : Time::Span = 60.seconds,
        max_connection_bytes : Int64? = nil,
        max_batch_bytes : Int32? = H2Grpc::DEFAULT_MAX_BATCH_BYTES,
        ipc_options : Arrow::IPC::WriteOptions = Arrow::IPC::WriteOptions.new,
        reconnect : Bool = true,
        tls_hostname : String? = nil,
        authority : String? = nil,
      ) : FlightClient
        check_headers(auth_token, headers)
        address = host.includes?(':') ? "[#{host}]:#{port}" : "#{host}:#{port}"
        dial = -> do
          connect_limit = connect_timeout || read_timeout || DEFAULT_CONNECT_TIMEOUT
          deadline = Time.instant + connect_limit
          tcp = TCPSocket.new(host, port, dns_timeout: nil, connect_timeout: connect_limit)
          begin
            tcp.write_timeout = connect_limit
            tcp.read_timeout = connect_limit
            tls = nil
            if tls_ctx = tls_context
              configure_tls_alpn(tls_ctx) if configure_alpn
              tls = TlsTransport.connect(tcp, tls_ctx, tls_hostname || host, deadline)
            end
            tcp.write_timeout = write_timeout
            tls.try(&.sender.write_timeout=(write_timeout))
            # Enforce read_timeout per stream rather than on the shared multiplexed TCP socket
            # so one timed-out stream never kills sibling streams.
            tcp.read_timeout = nil
            connected = new(
              tls || tcp,
              raw_socket: tcp,
              scheme: tls ? "https" : "http",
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
              authority: authority || address,
              keepalive_interval: keepalive_interval,
              keepalive_timeout: keepalive_timeout,
              max_connection_bytes: max_connection_bytes,
              max_batch_bytes: max_batch_bytes,
              ipc_options: ipc_options,
              tls_context: tls_context,
              first_frame_timeout: Math.max(deadline - Time.instant, 1.millisecond),
            )
            connected.address = address
            connected
          rescue ex
            tcp.close rescue nil
            raise ex
          end
        end
        client = dial.call
        client.redial = dial if reconnect
        client
      end

      protected def self.check_headers(auth_token : String?, headers : Hash(String, String)) : Nil
        auth_token.try { |token| H2Grpc.check_header("authorization", token) }
        headers.each { |name, value| H2Grpc.check_header(name.downcase, value) }
      end

      # Address this client was connected to.
      @address : String?

      # Leaves out credentials.
      def inspect(io : IO) : Nil
        io << "#<" << self.class << ' ' << @scheme << "://" << (@address || @authority)
        io << " closed" if closed?
        io << '>'
      end

      # :ditto:
      def pretty_print(pp : PrettyPrint) : Nil
        pp.text(inspect)
      end

      protected def address=(@address : String?)
      end

      protected def redial=(@redial : Proc(FlightClient)?)
      end

      # Creates a `FlightClient` over an already-connected `io` transport, sends the
      # HTTP/2 connection preface and SETTINGS frame, and spawns the background reader fiber.
      # `authority` is sent as the `:authority` pseudo-header, which gRPC servers require.
      #
      # NOTE: `io` is read and written by different fibers at once, which an
      # `OpenSSL::SSL::Socket` does not support in parallel execution contexts; `.connect`
      # takes care of that.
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
        stream_channel_capacity : Int32 = 16,
        @authority : String = "localhost",
        @keepalive_interval : Time::Span? = nil,
        @keepalive_timeout : Time::Span = 60.seconds,
        @max_connection_bytes : Int64? = nil,
        @max_batch_bytes : Int32? = H2Grpc::DEFAULT_MAX_BATCH_BYTES,
        @ipc_options : Arrow::IPC::WriteOptions = Arrow::IPC::WriteOptions.new,
        @tls_context : OpenSSL::SSL::Context::Client? = nil,
        @first_frame_timeout : Time::Span? = nil,
      )
        FlightClient.check_headers(auth_token, headers)
        @write_timeout = write_timeout
        # Kept for compatibility: queues are bounded by the flow-control window
        _ = stream_channel_capacity
        @headers = headers.dup
        @raw_socket ||= @io.as?(TCPSocket)
        if sock = @raw_socket
          sock.tcp_nodelay = true
          sock.keepalive = true
          sock.tcp_keepalive_idle = TCP_KEEPALIVE_IDLE
          sock.tcp_keepalive_interval = TCP_KEEPALIVE_INTERVAL
          sock.tcp_keepalive_count = TCP_KEEPALIVE_COUNT
          @first_frame_timeout.try { |time| sock.read_timeout = time }
        end
        sending : IO = @io
        case io = @io
        when TCPSocket
          io.buffer_size = 262_144
          @sender = sender = SocketSender.new(io)
          sending = SendBuffer.new(sender)
        when TlsTransport
          @sender = io.sender
        end
        @max_frame_size = @max_frame_size.clamp(H2Grpc::MIN_MAX_FRAME_SIZE, H2Grpc::MAX_MAX_FRAME_SIZE)
        if limit = @max_connection_bytes
          # A single message of the permitted size must fit
          @max_connection_bytes = Math.max(limit, Math.max(@max_message_bytes, @max_decompressed_bytes).to_i64)
        end
        @writer = H2Grpc::ConnectionWriter.new(sending, write_timeout: write_timeout)
        @budget = H2Grpc::ReceiveBudget.new(@initial_window, @max_connection_bytes, ->(bytes : UInt32) do
          @writer.enqueue_window_update(0_u32, bytes) unless @closed.get
          nil
        end)
        @writer.on_broken = -> { close_socket; nil }
        @writer.on_settings_applied = -> { @settings_received.set(true); signal_slot_freed }
        cache_request_headers
        @writer.write_raw_preface_and_settings(
          initial_window: @initial_window,
          max_frame_size: @max_frame_size
        )
        start_reader_fiber
        start_keepalive_fiber
      end

      # Returns `true` if this client was closed, or its connection was lost and not yet replaced.
      def closed? : Bool
        successor = @successor
        successor ? successor.closed? : @closed.get
      end

      # Returns `true` if the current connection can carry new RPCs: it is open, its HTTP/2
      # writer is healthy, and the server has not announced a shutdown (`GOAWAY`).
      def healthy? : Bool
        if successor = @successor
          return successor.healthy?
        end
        !@closed.get && !@draining.get && !@writer.closed?
      end

      # Requests `FlightInfo` (schema and endpoints) for `descriptor` via `GetFlightInfo`.
      def get_flight_info(
        descriptor : FlightDescriptor,
        headers : Hash(String, String)? = nil,
      ) : FlightInfo
        unary_rpc(PATH_GET_FLIGHT_INFO, descriptor, headers) { |bytes| FlightInfo.from_proto(bytes) }
      end

      # Requests only the serialized schema for `descriptor` via `GetSchema`.
      def get_schema(
        descriptor : FlightDescriptor,
        headers : Hash(String, String)? = nil,
      ) : SchemaResult
        unary_rpc(PATH_GET_SCHEMA, descriptor, headers) { |bytes| SchemaResult.from_proto(bytes) }
      end

      # Starts the query of `descriptor` or polls its progress via `PollFlightInfo`. Until
      # `PollInfo#complete?`, call it again with `PollInfo#descriptor`.
      def poll_flight_info(
        descriptor : FlightDescriptor,
        headers : Hash(String, String)? = nil,
      ) : PollInfo
        unary_rpc(PATH_POLL_FLIGHT_INFO, descriptor, headers) { |bytes| PollInfo.from_proto(bytes) }
      end

      # Lists available flights matching `criteria` via `ListFlights`.
      def list_flights(
        criteria : Criteria = Criteria.new,
        headers : Hash(String, String)? = nil,
      ) : Array(FlightInfo)
        stream_rpc_map(PATH_LIST_FLIGHTS, criteria, headers) { |bytes| FlightInfo.from_proto(bytes) }
      end

      # Invokes a server action via `DoAction` and returns all streamed `ActionResult`s.
      def do_action(
        action : Action,
        headers : Hash(String, String)? = nil,
      ) : Array(ActionResult)
        stream_rpc_map(PATH_DO_ACTION, action, headers) { |bytes| ActionResult.from_proto(bytes) }
      end

      # Lists the action types supported by the server via `ListActions`.
      def list_actions(headers : Hash(String, String)? = nil) : Array(ActionType)
        stream_rpc_map(PATH_LIST_ACTIONS, Empty.new, headers) { |bytes| ActionType.from_proto(bytes) }
      end

      # Asks the server to cancel the query behind `info` (the `CancelFlightInfo` action).
      def cancel_flight_info(info : FlightInfo, headers : Hash(String, String)? = nil) : CancelStatus
        results = do_action(Action.new("CancelFlightInfo", CancelFlightInfoRequest.new(info).to_proto), headers)
        raise Error.new("CancelFlightInfo returned no result") if results.empty?
        CancelFlightInfoResult.from_proto(results[0].body).status
      end

      # Asks the server to extend the expiration time of `endpoint` (the `RenewFlightEndpoint`
      # action) and returns the renewed endpoint.
      def renew_flight_endpoint(endpoint : FlightEndpoint, headers : Hash(String, String)? = nil) : FlightEndpoint
        results = do_action(Action.new("RenewFlightEndpoint", RenewFlightEndpointRequest.new(endpoint).to_proto), headers)
        raise Error.new("RenewFlightEndpoint returned no result") if results.empty?
        FlightEndpoint.from_proto(results[0].body)
      end

      # Executes `DoGet` and returns the raw decoded `FlightData` messages
      # (useful for protocols that carry custom `app_metadata` frames).
      def do_get_raw(
        ticket : Ticket,
        headers : Hash(String, String)? = nil,
      ) : Array(FlightData)
        stream_rpc_map(PATH_DO_GET, ticket, headers) { |bytes| FlightData.from_proto(bytes) }
      end

      # Executes `DoGet` and returns a true incremental streaming `Arrow::BatchStream`
      # decoding batches on-the-fly into `pool`.
      def do_get_stream(
        ticket : Ticket,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        headers : Hash(String, String)? = nil,
        on_close : Proc(Nil)? = nil,
        known_schema : Arrow::Schema? = nil,
      ) : FlightDataReader
        do_get(ticket, pool, headers: headers, on_close: on_close, known_schema: known_schema)
      end

      # Executes `DoGet` for `ticket` and returns an incremental stream of batches, and of
      # `app_metadata` through `FlightDataReader#next_chunk`.
      # If the stream's schema equals `known_schema`, that instance is reused as its `#schema`.
      # `on_close` is called once the stream has ended, was closed, or could not be opened.
      def do_get(
        ticket : Ticket,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        headers : Hash(String, String)? = nil,
        on_close : Proc(Nil)? = nil,
        known_schema : Arrow::Schema? = nil,
      ) : FlightDataReader
        reader = nil
        begin
          retry_refused do
            call = start_call(PATH_DO_GET, ticket, headers)
            reader = ClientDataReader.new(call, pool, known_schema)
            # Batches follow the schema of the stream. What `FlightInfo` advertised may differ
            # (e.g. servers that unpack dictionaries), so `known_schema` cannot replace it.
            reader.schema? || raise Error.new("DoGet returned no schema FlightData")
            reader.on_close = on_close
            reader
          end
        rescue ex
          reader.try(&.discard)
          on_close.try(&.call)
          raise ex
        end
      end

      # Streams batches from `stream` to the server via `DoPut`, releasing each
      # local batch as soon as it is transmitted. The `app_metadata` of a `FlightChunkStream` is
      # sent as well. Returns everything the server answered.
      def do_put(
        descriptor : FlightDescriptor,
        stream : Arrow::BatchStream,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        headers : Hash(String, String)? = nil,
      ) : Array(PutResult)
        put = begin
          RetryGuard.consume(stream)
          start_put(descriptor, pool, headers)
        rescue ex
          stream.close
          raise ex
        end
        begin
          put.send_all(stream)
          put.finish
        ensure
          put.close
        end
      end

      # Starts a `DoPut` whose batches are sent, and whose `PutResult`s are read, step by step.
      #
      # ```
      # put = client.start_put(Arrow::Flight::FlightDescriptor.for_path(["events"]))
      # begin
      #   put.write(batch, "first".to_slice)
      #   ack = put.read_result?
      #   put.finish
      # ensure
      #   put.close
      # end
      # ```
      def start_put(
        descriptor : FlightDescriptor,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        headers : Hash(String, String)? = nil,
      ) : FlightPut
        FlightPut.new(open_call(PATH_DO_PUT, headers), descriptor, pool)
      end

      # Starts a `DoExchange`, which sends and receives independently of each other: one fiber
      # may write while another reads.
      #
      # ```
      # exchange = client.do_exchange(Arrow::Flight::FlightDescriptor.for_command("transform"))
      # begin
      #   exchange.write(batch)
      #   exchange.done_writing
      #   exchange.reader.each_batch(&.release)
      # ensure
      #   exchange.close
      # end
      # ```
      def do_exchange(
        descriptor : FlightDescriptor,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        headers : Hash(String, String)? = nil,
      ) : FlightExchange
        FlightExchange.new(open_call(PATH_DO_EXCHANGE, headers), descriptor, pool)
      end

      # Performs a `Handshake`, exchanging opaque payloads in the block.
      #
      # ```
      # token = client.handshake do |stream|
      #   stream.write("secret".to_slice)
      #   stream.read
      # end
      # ```
      def handshake(headers : Hash(String, String)? = nil, & : ClientHandshake -> T) : T forall T
        stream = ClientHandshake.new(open_call(PATH_HANDSHAKE, headers))
        begin
          result = yield stream
          stream.finish
          result
        ensure
          stream.close
        end
      end

      # Logs in with user name and password, sent as an `authorization: Basic` header of a
      # `Handshake`. The `authorization` value the server answers with is sent with every RPC
      # from then on, and returned.
      def authenticate_basic_token(user : String, password : String) : String
        authenticate_basic_token?(user, password) ||
          raise RpcError.new(PATH_HANDSHAKE, 16, "The server did not return an authorization header")
      end

      # Like `#authenticate_basic_token`, but returns `nil` if the server accepts the login without
      # answering with an `authorization` value.
      def authenticate_basic_token?(user : String, password : String) : String?
        stream = ClientHandshake.new(open_call(PATH_HANDSHAKE, {
          "authorization" => "Basic #{Base64.strict_encode("#{user}:#{password}")}",
        }))
        begin
          stream.finish
          token = stream.response_headers["authorization"]?
          set_credential("authorization", token) if token
          token
        ensure
          stream.close
        end
      end

      # Logs in with a `BasicAuth` payload in a `Handshake`. The token the server answers with is
      # sent with every RPC from then on (as `auth-token-bin`), and returned.
      def authenticate(user : String, password : String) : Bytes
        token = handshake do |stream|
          stream.write(BasicAuth.new(user, password).to_proto)
          stream.done_writing
          stream.read || raise RpcError.new(PATH_HANDSHAKE, 16, "The server did not return a token")
        end
        use_token(token)
        token
      end

      # Sends `token`, obtained through a custom `#handshake`, with every RPC from now on.
      def use_token(token : Bytes) : Nil
        set_credential("auth-token-bin", Base64.strict_encode(token))
      end

      # Sends `value` as the `authorization` header of every RPC from now on.
      def use_authorization(value : String) : Nil
        set_credential("authorization", value)
      end

      # Sends the header field `name` with every RPC from now on, in addition to the `headers` the
      # client was created with.
      def set_header(name : String, value : String) : Nil
        H2Grpc.check_header(name.downcase, value)
        @headers_mutex.write do
          @credentials = @credentials.merge({name.downcase => value})
          @cached_req_headers.clear
        end
      end

      # Sends an HTTP/2 `GOAWAY`, closes the underlying transport, and fails any active streams.
      def close : Nil
        successors = @redial_mutex.synchronize do
          @closed_by_owner = true
          @retired.dup.tap do |list|
            @retired.clear
            @successor.try { |successor| list << successor }
          end
        end
        successors.each(&.close)
        unless @closed.swap(true)
          @writer.goaway_and_drain(0_u32, H2Grpc::ERR_NO_ERROR)
          fail_all_streams(Error.new("FlightClient closed"))
        end
        close_transport
      end

      # Header fields obtained by `#authenticate`, `#authenticate_basic_token`, `#use_token`,
      # `#use_authorization` or `#set_header`.
      def credentials : Hash(String, String)
        @headers_mutex.read { @credentials }
      end

      # :nodoc:
      #
      # Whether the server has sent nothing at all for that long.
      def silent_for?(time : Time::Span?) : Bool
        time.nil? || @activity.silence >= time
      end

      # :nodoc:
      def connected_to?(host : String, port : Int32, tls : Bool) : Bool
        tls == (@scheme == "https") && (@address || @authority) == (host.includes?(':') ? "[#{host}]:#{port}" : "#{host}:#{port}")
      end

      private def set_credential(name : String, value : String) : Nil
        H2Grpc.check_header(name, value)
        @headers_mutex.write do
          @credentials = @credentials.reject("authorization", "auth-token-bin").merge!({name => value})
          @cached_req_headers.clear
        end
      end

      # Ends the connection at once, whatever other fibers are doing with it.
      private def close_socket : Nil
        @sender.try(&.close)
        @raw_socket.try { |socket| socket.close rescue nil }
      end

      private def close_transport : Nil
        return if @transport_closed.swap(true)
        @writer.close
        # Not flushed: the peer may have stopped reading
        close_socket unless @io.is_a?(TlsTransport)
        @io.close rescue nil
        close_socket
        @closing.close
        signal_slot_freed
      end

      # Returns the client whose connection carries new RPCs, replacing a lost one.
      private def connection : FlightClient
        redial = @redial
        return self unless redial
        # Fast path without the lock: a client in use rarely loses its connection
        return self if @successor.nil? && healthy? && !@closed_by_owner
        @redial_mutex.synchronize do
          raise IO::Error.new("FlightClient connection is closed") if @closed_by_owner
          current = @successor || self
          return current if current.healthy?
          fresh = redial.call
          @retired.reject!(&.closed?)
          @successor.try { |former| @retired << former unless former.closed? }
          @successor = fresh
          fresh
        end
      end

      # Repeats an RPC once if the server refused to process it, e.g. because it was sent on a
      # connection that the server was about to close.
      private def retry_refused(&)
        yield
      rescue ex : RefusedError
        raise ex unless @redial
        yield
      end

      # Unregisters stream `sid` and lets a caller waiting in `#await_stream_slot` proceed.
      private def remove_stream(sid : UInt32) : H2Grpc::InboundStream?
        removed = @streams_mutex.synchronize { @streams.delete(sid) }
        signal_slot_freed if removed
        removed
      end

      private def signal_slot_freed : Nil
        select
        when @slot_freed.send(nil)
        else
        end
      end

      # Yields with `@stream_id_mutex` held as soon as the server's
      # SETTINGS_MAX_CONCURRENT_STREAMS permits another stream (other gRPC clients wait as well)
      # instead of having the excess streams refused. The block must register the stream.
      private def with_stream_slot(& : -> T) : T forall T
        deadline = @read_timeout.try { |t| Time.instant + t }
        scope = CallScope.current?
        waited = false
        begin
          loop do
            scope.try(&.check!)
            limit = 0_u64
            @stream_id_mutex.synchronize do
              if @closed.get || @draining.get || @writer.closed?
                raise RefusedError.new("FlightClient connection is closed")
              end
              limit = @settings_received.get ? @writer.peer_max_concurrent_streams.to_u64 : INITIAL_MAX_CONCURRENT_STREAMS.to_u64
              return yield if @streams_mutex.synchronize { @streams.size.to_u64 < limit }
            end
            waited = true
            await_freed_slot(deadline, scope, limit)
          end
        ensure
          # One signal may stand for several free slots, or have come too late for this fiber
          signal_slot_freed if waited
        end
      end

      private def await_freed_slot(deadline : Time::Instant?, scope : CallScope?, limit : UInt64) : Nil
        left = deadline ? Math.max(deadline - Time.instant, Time::Span.zero) : 1.hour
        cancelled = scope ? scope.cancelled : Channel(Nil).new
        select
        when @slot_freed.receive
        when cancelled.receive?
        when timeout(left)
          raise IO::TimeoutError.new("Timed out waiting for an available HTTP/2 stream (limit #{limit})") if deadline
        end
      end

      # Must be called with `@stream_id_mutex` held.
      private def allocate_stream_id : UInt32
        sid = @next_stream_id
        if sid >= MAX_STREAM_ID
          @draining.set(true)
          raise RefusedError.new("FlightClient connection exhausted its HTTP/2 stream IDs") if sid > MAX_STREAM_ID
        end
        @next_stream_id += 2_u32
        sid
      end

      protected def cancel_stream(sid : UInt32, receiver : H2Grpc::InboundStream, error : Exception? = nil) : Nil
        existed = !remove_stream(sid).nil?
        receiver.cancel_and_drain(error)
        @writer.finish_stream(sid)
        if existed && !@closed.get
          @writer.enqueue_rst_stream(sid, H2Grpc::ERR_CANCEL) rescue nil
        end
      end

      protected def finish_stream_local(sid : UInt32) : Nil
        remove_stream(sid)
        @writer.finish_stream(sid)
      end

      protected getter writer : H2Grpc::ConnectionWriter

      private def build_request_headers(
        path : String,
        extra_headers : Hash(String, String)?,
      ) : Array({String, String})
        hdrs = [
          {":method", "POST"},
          {":scheme", @scheme},
          {":authority", @authority},
          {":path", path},
          {"content-type", "application/grpc"},
          {"te", "trailers"},
          {"grpc-accept-encoding", "identity, gzip, zstd"},
        ]
        if comp = @compression
          hdrs << {"grpc-encoding", comp}
        end
        # Later sources replace earlier ones
        fields = {} of String => String
        if tok = @auth_token
          fields["authorization"] = tok.starts_with?("Bearer ") ? tok : "Bearer #{tok}"
        end
        @headers.each { |k, v| fields[k.downcase] = v }
        @credentials.each { |k, v| fields[k] = v }
        extra_headers.try &.each do |name, value|
          name = name.downcase
          H2Grpc.check_header(name, value)
          fields[name] = value
        end
        fields.each { |k, v| hdrs << {k, v} }
        hdrs
      end

      private def cache_request_headers : Nil
        @headers_mutex.write do
          {PATH_GET_FLIGHT_INFO, PATH_GET_SCHEMA, PATH_DO_GET, PATH_DO_PUT, PATH_DO_ACTION}.each do |path|
            @cached_req_headers[path] = H2Grpc::Hpack.encode_headers(build_request_headers(path, nil))
          end
        end
      end

      private def encoded_request_headers(path : String, extra_headers : Hash(String, String)?) : Bytes
        if extra_headers.nil?
          if cached = @headers_mutex.read { @cached_req_headers[path]? }
            return cached
          end
          @headers_mutex.write do
            @cached_req_headers[path] = H2Grpc::Hpack.encode_headers(build_request_headers(path, nil))
          end
        else
          @headers_mutex.read { H2Grpc::Hpack.encode_headers(build_request_headers(path, extra_headers)) }
        end
      end

      # Starts an RPC whose request is the single `message`.
      private def start_call(path : String, message, extra_headers : Hash(String, String)?) : ClientCall
        stack_buf = uninitialized StaticArray(UInt8, 2048)
        fw = Protobuf::FastWriter.new(stack_buf.to_unsafe, 2048, false)
        begin
          message.encode_to(Protobuf::FastWriterRef.new(pointerof(fw)))
          connection.open_stream(path, encoded_request_headers(path, extra_headers), fw.to_slice)
        ensure
          fw.free
        end
      end

      # Starts an RPC whose request messages follow.
      private def open_call(path : String, extra_headers : Hash(String, String)?) : ClientCall
        encoded = encoded_request_headers(path, extra_headers)
        retry_refused { connection.open_stream(path, encoded, nil) }
      end

      # Opens a stream on this connection. With `message`, HEADERS and the complete request are
      # sent in one write.
      protected def open_stream(path : String, encoded_hdrs : Bytes, message : Bytes?) : ClientCall
        raise RefusedError.new("FlightClient connection is closed") if @closed.get
        receiver = H2Grpc::InboundStream.new(
          @max_message_bytes, @max_decompressed_bytes, initial_window: @initial_window, budget: @budget
        )

        # Allocate stream ID and transmit opening HEADERS atomically under
        # `@stream_id_mutex` so client-initiated HTTP/2 stream IDs arrive on the
        # wire in strictly increasing order (RFC 7540 Section 5.1.1) even under
        # high-concurrency multi-threaded multiplexing.
        complete = message.nil?
        sid = with_stream_slot do
          s = allocate_stream_id
          receiver.on_window_update = ->(inc : UInt32) do
            @writer.enqueue_window_update(s, inc) unless @closed.get
            nil
          end
          @streams_mutex.synchronize { @streams[s] = receiver }
          @writer.register_stream(s)
          begin
            if message && 5 + message.bytesize <= H2Grpc::MIN_MAX_FRAME_SIZE
              complete = @writer.write_headers_and_grpc_message(
                s, encoded_hdrs, message, end_stream: true, compression: @compression, wait: false
              )
            else
              @writer.write_headers(s, encoded_hdrs, end_stream: false)
            end
          rescue ex
            remove_stream(s)
            @writer.finish_stream(s)
            receiver.cancel_and_drain
            if ex.is_a?(IO::Error) && !ex.is_a?(IO::TimeoutError)
              # The server cannot have received the complete request
              raise RefusedError.new(ex.message, cause: ex)
            end
            raise ex
          end
          s
        end
        # The reader may have ended the connection just before the stream was registered. The server
        # may have processed the RPC nevertheless.
        if @closed.get
          receiver.fail(refusal(sid, IO::Error.new("FlightClient connection is closed")))
        end

        call = ClientCall.new(self, path, sid, receiver)
        if message && !complete
          begin
            # May have to wait for flow-control window, which must not block other RPCs
            call.write { @writer.write_grpc_message(sid, message, end_stream: true, compression: @compression) }
          rescue ex
            call.close
            raise ex
          end
        end
        call
      end

      private def unary_rpc(
        path : String,
        message,
        extra_headers : Hash(String, String)?,
        & : Bytes -> T
      ) : T forall T
        retry_refused do
          call = start_call(path, message, extra_headers)
          begin
            result : T? = nil
            got_result = false
            while response = call.receive
              begin
                unless got_result
                  result = yield response.bytes
                  got_result = true
                end
              ensure
                response.release
              end
            end
            raise Error.new("Flight unary RPC #{path} returned no response message") unless got_result
            result.as(T)
          ensure
            call.close
          end
        end
      end

      private def stream_rpc_map(
        path : String,
        message,
        extra_headers : Hash(String, String)?,
        & : Bytes -> T
      ) : Array(T) forall T
        retry_refused do
          call = start_call(path, message, extra_headers)
          begin
            results = [] of T
            while response = call.receive
              begin
                results << yield response.bytes
              ensure
                response.release
              end
            end
            results
          ensure
            call.close
          end
        end
      end

      private def start_keepalive_fiber : Nil
        return unless interval = @keepalive_interval
        tick = (Math.min(interval, @keepalive_timeout) / 4).clamp(1.millisecond, 1.second)
        spawn(name: "flight-client-keepalive") do
          pinged_at : Time::Instant? = nil
          loop do
            select
            when @closing.receive?
              break
            when timeout(tick)
            end
            if @streams_mutex.synchronize { @streams.empty? }
              # gRPC servers do not expect PINGs without an active RPC
              pinged_at = nil
              @activity.touch
              next
            end
            silence = @activity.silence
            if at = pinged_at
              waited = Time.instant - at
              if silence < waited
                pinged_at = nil
              elsif waited >= @keepalive_timeout
                @closed.set(true)
                @writer.close
                fail_all_streams(IO::TimeoutError.new("Flight server did not respond to a keepalive PING"))
                close_socket
                break
              end
            elsif silence >= interval
              pinged_at = Time.instant
              @writer.enqueue_ping("keepaliv".to_slice)
            end
          rescue H2Grpc::ResourceLimitError
            # The server does not read either; the timeout applies all the same
          end
        end
      end

      private def start_reader_fiber : Nil
        spawn(name: "flight-client-reader") do
          frame_scratch = H2Grpc::BufferPool.checkout(65_536)
          pending_hdr_buf = H2Grpc::BufferPool.checkout(1024)
          begin
            read_frames(frame_scratch, pending_hdr_buf)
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
            # `#close` may never be called on, or may return early for, a connection the server
            # ended; do not leave its socket to the garbage collector.
            close_transport
          end
        end
      end

      private def read_frames(frame_scratch : H2Grpc::NativeByteBuffer, pending_hdr_buf : H2Grpc::NativeByteBuffer) : Nil
        pending_hdr_stream : UInt32? = nil
        pending_hdr_end_stream = false
        max_frame_size = @max_frame_size.to_i32
        guard = H2Grpc::FrameGuard.new
        first = true

        until @closed.get
          frame = H2Grpc.read_frame_into(@io, frame_scratch, max_frame_size: max_frame_size, activity: @activity)
          break unless frame
          if first
            first = false
            # The server has shown that it speaks HTTP/2 within the time to connect
            @raw_socket.try(&.read_timeout=(nil)) if @first_frame_timeout
          end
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
              # not `@hpack_decoder`, whose bound is the size advertised in our own SETTINGS.
              @writer.enqueue_peer_settings(entries)
            end
          when H2Grpc::FRAME_PING
            guard.useless
            H2Grpc.validate_ping(frame)
            @writer.enqueue_ping_ack(frame.payload) unless frame.ack?
          when H2Grpc::FRAME_WINDOW_UPDATE
            inc = H2Grpc.parse_window_update(frame.payload)
            guard.window_update(inc)
            @writer.on_window_update(frame.stream_id, inc)
          when H2Grpc::FRAME_GOAWAY
            @draining.set(true)
            signal_slot_freed
            break if fail_streams_after_goaway(frame.payload)
          when H2Grpc::FRAME_RST_STREAM
            code = H2Grpc.parse_rst_stream(frame.payload)
            @writer.on_stream_reset(frame.stream_id)
            if rec = remove_stream(frame.stream_id)
              message = "Flight stream #{frame.stream_id} reset by server (error_code=#{code})"
              rec.fail(code == H2Grpc::ERR_REFUSED_STREAM ? RefusedError.new(message) : Error.new(message))
            else
              guard.useless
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
            raise H2Grpc::ProtocolError.new("Unexpected CONTINUATION frame") unless pending_hdr_stream
            guard.continuation
            if pending_hdr_buf.size + frame.payload.size > H2Grpc::MAX_HEADER_LIST_BYTES
              raise H2Grpc::ResourceLimitError.new("HTTP/2 header block exceeds #{H2Grpc::MAX_HEADER_LIST_BYTES} bytes")
            end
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
            guard.data(frame)
            if rec = @streams_mutex.synchronize { @streams[frame.stream_id]? }
              begin
                data = frame.payload.size > 0 ? H2Grpc.strip_data_payload(frame) : Bytes.empty
                remove_stream(frame.stream_id) if frame.end_stream?
                rec.push_data_frame(frame.payload.size.to_u32, data, frame.end_stream?)
              rescue ex
                remove_stream(frame.stream_id)
                rec.fail(ex)
                # The server is still sending: tell it to stop
                @writer.enqueue_rst_stream(frame.stream_id, H2Grpc::ERR_CANCEL) unless frame.end_stream?
              end
            end
            @budget.on_data_frame(frame.payload.size.to_u32)
          else
            # PRIORITY hints and unknown frames are ignored
            guard.useless
          end
          break if @draining.get && @streams_mutex.synchronize { @streams.empty? } && !@closed.get
        end
      end

      # Fails streams the server will not process (IDs above the GOAWAY's last-stream-id).
      # Returns `true` if the connection cannot serve the remaining ones either.
      private def fail_streams_after_goaway(payload : Bytes) : Bool
        raise H2Grpc::FrameSizeError.new("GOAWAY payload size must be >= 8, got #{payload.size}") if payload.size < 8
        last_id = IO::ByteFormat::BigEndian.decode(UInt32, payload[0, 4]) & 0x7FFF_FFFF_u32
        code = IO::ByteFormat::BigEndian.decode(UInt32, payload[4, 4])
        detail = payload.size > 8 ? ": #{String.new(payload[8..]).scrub}" : ""
        message = "Flight server sent GOAWAY (error_code=#{code})#{detail}"
        last_id = Math.min(@last_processed_id.min(last_id), last_id)
        refused = @streams_mutex.synchronize { @streams.keys.select { |id| id > last_id } }
        refused.each do |id|
          @writer.on_stream_reset(id)
          remove_stream(id).try(&.fail(RefusedError.new(message)))
        end
        return false if code == H2Grpc::ERR_NO_ERROR
        fail_all_streams(IO::Error.new(message))
        true
      end

      private def apply_response_headers(
        stream_id : UInt32,
        decoded_hdrs : Hash(String, String),
        end_stream : Bool,
      ) : Nil
        rec = @streams_mutex.synchronize { @streams[stream_id]? }
        return unless rec

        rec.merge_metadata(decoded_hdrs)
        if enc = decoded_hdrs["grpc-encoding"]?
          rec.decoder.encoding = enc
          rec.decoder.gzip = (enc == "gzip")
        end
        if st = decoded_hdrs["grpc-status"]?
          rec.grpc_status = st
        end
        if msg = decoded_hdrs["grpc-message"]?
          rec.grpc_message = H2Grpc.decode_grpc_message_text(msg)
        end
        http_status = decoded_hdrs[":status"]?
        # Informational responses precede the actual one
        foreign = http_status && http_status != "200" && !http_status.starts_with?('1') && rec.grpc_status.nil?
        return unless end_stream || foreign
        remove_stream(stream_id)
        if foreign
          # Not a gRPC response at all, e.g. an error page from a proxy
          rec.finish(grpc_status_for_http(http_status.to_s), "HTTP status #{http_status}")
          @writer.enqueue_rst_stream(stream_id, H2Grpc::ERR_CANCEL) unless end_stream
        else
          rec.finish
        end
        # Unblock an upload still waiting for flow-control window on the finished stream
        @writer.on_stream_reset(stream_id)
      end

      # gRPC "HTTP to gRPC Status Code Mapping" for responses lacking `grpc-status`.
      private def grpc_status_for_http(status : String) : String
        case status
        when "400"                      then "13" # INTERNAL
        when "401"                      then "16" # UNAUTHENTICATED
        when "403"                      then "7"  # PERMISSION_DENIED
        when "404"                      then "12" # UNIMPLEMENTED
        when "429", "502", "503", "504" then "14" # UNAVAILABLE
        else                                 "2"  # UNKNOWN
        end
      end

      private def fail_all_streams(ex : Exception) : Nil
        remaining = @streams_mutex.synchronize do
          list = @streams.to_a
          @streams.clear
          list
        end
        remaining.each { |id, stream| stream.fail(refusal(id, ex)) }
      end

      # What the RPC `stream_id` fails with if the connection ended because of `ex`.
      private def refusal(stream_id : UInt32, ex : Exception) : Exception
        stream_id > @last_processed_id.get ? RefusedError.new(ex.message, cause: ex) : ex
      end

      # :nodoc:
      #
      # One RPC in progress. Its connection is the one the RPC was started on.
      class ClientCall
        getter client : FlightClient
        getter path : String
        getter stream_id : UInt32
        @done = Atomic(Bool).new(false)
        # How the RPC ended, once that was received.
        @outcome : H2Grpc::StreamTrailer | Exception | Nil

        # Why another fiber cancelled the RPC.
        @cancellation : CancelledError?
        @scope : CallScope?
        @retry_guard : RetryGuard?

        getter inbound : H2Grpc::InboundStream

        def initialize(@client : FlightClient, @path : String, @stream_id : UInt32, @inbound : H2Grpc::InboundStream)
          @retry_guard = RetryGuard.current?.tap(&.try(&.call_started))
          if scope = CallScope.current?
            @scope = scope
            scope.add(self)
          end
        end

        # Response headers and trailers received so far.
        def metadata : Hash(String, String)
          @inbound.metadata
        end

        # Takes the next response message, or returns `nil` once the RPC has succeeded. Raises if
        # it failed.
        def receive : H2Grpc::PooledMessage?
          if @done.get
            @cancellation.try { |error| raise error }
            return nil
          end
          event = begin
            @inbound.receive?(@client.read_timeout)
          rescue ex
            close
            raise ex
          end
          return event if event.is_a?(H2Grpc::PooledMessage)
          @outcome = event
          # After an error found in the response itself, the server is still sending
          event.is_a?(Exception) ? close : finish
          case event
          when H2Grpc::StreamTrailer
            raise rpc_error(event) unless event.ok?
          when Exception
            note_refusal(event)
            raise event
          else
            raise Error.new("Flight stream closed unexpectedly without trailer during #{@path}")
          end
        end

        # Runs a write to the request stream. If it fails because the server ended the RPC, raises
        # the server's reason; an RPC that ended successfully needs no more data. Returns `false`
        # in that case.
        def write(&) : Bool
          return false if ended_successfully?
          begin
            yield
            true
          rescue ex : Error | IO::Error | OpenSSL::SSL::Error
            case terminal = outcome
            when H2Grpc::StreamTrailer
              return false if terminal.ok?
              raise rpc_error(terminal)
            when Exception
              note_refusal(terminal)
              raise terminal
            end
            raise ex
          end
        end

        # The server has completed the RPC without error.
        def ended_successfully? : Bool
          terminal = outcome
          terminal.is_a?(H2Grpc::StreamTrailer) && terminal.ok?
        end

        # How the RPC ended, whether or not the reading side has got there yet.
        private def outcome : H2Grpc::StreamTrailer | Exception | Nil
          @outcome || @inbound.terminal_event?
        end

        # Ends the RPC, cancelling it if it is still running.
        def close : Nil
          return if @done.swap(true)
          @scope.try(&.delete(self))
          @client.cancel_stream(@stream_id, @inbound)
        end

        # Cancels the RPC, unless it has ended, on behalf of another fiber: the one that uses it
        # gets `error`.
        def cancel(error : CancelledError) : Nil
          return if @done.get
          @cancellation = error
          return if @done.swap(true)
          @client.cancel_stream(@stream_id, @inbound, error)
        end

        private def note_refusal(error : Exception) : Nil
          return unless error.is_a?(RefusedError)
          @retry_guard.try(&.call_refused)
          @retry_guard = nil
        end

        private def finish : Nil
          return if @done.swap(true)
          @scope.try(&.delete(self))
          @client.finish_stream_local(@stream_id)
          @inbound.cancel_and_drain
        end

        private def rpc_error(trailer : H2Grpc::StreamTrailer) : RpcError
          RpcError.new(@path, trailer.status.to_i? || 2, trailer.message)
        end
      end

      # Receiving half of `DoGet` and `DoExchange` on a client.
      private class ClientDataReader < FlightDataReader
        def initialize(
          @call : ClientCall,
          pool : Arrow::MemoryPool,
          known_schema : Arrow::Schema? = nil,
        )
          super(pool, known_schema, @call.inbound)
        end

        # Called once when the RPC has ended.
        def on_close=(@on_close : Proc(Nil)?)
        end

        protected def next_message : H2Grpc::PooledMessage?
          message = begin
            @call.receive
          rescue ex
            release_owner
            raise ex
          end
          release_owner unless message
          message
        end

        def next_chunk : FlightChunk?
          super
        rescue ex
          # Undecodable data also ends the stream
          close
          raise ex
        end

        def close : Nil
          discard
          release_owner
        end

        # Ends the RPC without notifying the owner.
        def discard : Nil
          @finished = true
          while chunk = @ahead.shift?
            chunk.release
          end
          @call.close
          release_dictionaries
        end

        private def release_owner : Nil
          if callback = @on_close
            @on_close = nil
            callback.call
          end
        end
      end
    end

    # Sending half of an RPC that streams record batches to the server.
    abstract class FlightUpload
      @writer : FlightDataWriter
      @done_writing = false

      # :nodoc:
      def initialize(@call : FlightClient::ClientCall, descriptor : FlightDescriptor, pool : Arrow::MemoryPool)
        client = @call.client
        @writer = FlightDataWriter.new(
          client.writer, @call.stream_id, pool, client.compression, client.max_batch_bytes,
          descriptor: descriptor, ipc_options: client.ipc_options
        )
      end

      # Announces the schema of the batches that follow. `#write` does so if necessary; call it
      # to send a stream without batches, or with other `ipc_options` than the client's.
      def begin(schema : Arrow::Schema, ipc_options : Arrow::IPC::WriteOptions? = nil) : Nil
        @call.write { @writer.begin(schema, ipc_options) }
      end

      # Sends `batch`, optionally with `app_metadata`, waiting while the server is not ready to
      # receive it. The caller keeps ownership of `batch`.
      #
      # Raises the server's error if it has ended the RPC. Does nothing if the server has
      # completed the RPC successfully, see `#completed?`.
      def write(batch : Arrow::RecordBatch, app_metadata : Bytes? = nil) : Nil
        @call.write { @writer.write(batch, app_metadata) }
      end

      # Sends a message that carries only `app_metadata`.
      def write_metadata(app_metadata : Bytes) : Nil
        @call.write { @writer.write_metadata(app_metadata) }
      end

      # Sends all of `stream`, taking ownership of it. The `app_metadata` of a
      # `FlightChunkStream` is sent as well.
      def write_all(stream : Arrow::BatchStream) : Nil
        RetryGuard.consume(stream)
        send_all(stream)
      end

      protected def send_all(stream : Arrow::BatchStream) : Nil
        @call.write do
          @writer.begin(stream.schema) unless @writer.schema
          @writer.write_all(stream) { !completed? }
        end
      ensure
        stream.close
      end

      # Tells the server that nothing more will be sent.
      def done_writing : Nil
        return if @done_writing
        @done_writing = true
        @writer.release_buffer
        @call.write { @call.client.writer.write_data(@call.stream_id, Bytes.empty, end_stream: true) }
      end

      # Returns `true` if the server has completed the RPC successfully, even if it did not read
      # everything that was sent.
      def completed? : Bool
        @call.ended_successfully?
      end

      # Releases the resources of the RPC, cancelling it unless it has completed.
      def close : Nil
        @writer.release_buffer
        @call.close
      end
    end

    # A `DoPut` in progress, created by `FlightClient#start_put`.
    #
    # One fiber may write while another reads results.
    class FlightPut < FlightUpload
      # Waits for the next `PutResult`, returning `nil` once the server has completed the RPC.
      # Raises the server's error if it failed.
      def read_result? : PutResult?
        if message = @call.receive
          begin
            PutResult.from_proto(message.bytes)
          ensure
            message.release
          end
        end
      end

      # Ends the upload, waits until the server has completed it, and returns the `PutResult`s
      # that were not read yet.
      def finish : Array(PutResult)
        done_writing
        results = [] of PutResult
        while result = read_result?
          results << result
        end
        results
      end
    end

    # A `DoExchange` in progress, created by `FlightClient#do_exchange`.
    #
    # One fiber may write while another reads.
    class FlightExchange < FlightUpload
      # What the server sends.
      getter reader : FlightDataReader

      # :nodoc:
      def initialize(call : FlightClient::ClientCall, descriptor : FlightDescriptor, pool : Arrow::MemoryPool)
        super
        @reader = FlightClient.data_reader(call, pool)
        # Servers need the descriptor to choose a handler, which may be the first to speak
        @call.write { @writer.send_descriptor }
      end

      # Ends the upload, then receives and discards the rest of the response. Raises the server's
      # error if the RPC failed.
      def finish : Nil
        done_writing
        @reader.drain
      end
    end

    # Client side of a `Handshake`: a bidirectional stream of opaque payloads.
    class ClientHandshake
      # :nodoc:
      def initialize(@call : FlightClient::ClientCall)
        @done_writing = false
      end

      # Sends `payload` to the server.
      def write(payload : Bytes, protocol_version : UInt64 = 0_u64) : Nil
        message = HandshakeRequest.new(protocol_version, payload).to_proto
        client = @call.client
        @call.write { client.writer.write_grpc_message(@call.stream_id, message, compression: client.compression) }
      end

      # Waits for the server's next payload, returning `nil` once it has completed the handshake.
      def read : Bytes?
        if message = @call.receive
          begin
            HandshakeResponse.from_proto(message.bytes).payload
          ensure
            message.release
          end
        end
      end

      # Tells the server that nothing more will be sent.
      def done_writing : Nil
        return if @done_writing
        @done_writing = true
        @call.write { @call.client.writer.write_data(@call.stream_id, Bytes.empty, end_stream: true) }
      end

      # Header fields and trailers the server has sent so far.
      def response_headers : Hash(String, String)
        @call.metadata
      end

      # Waits until the server has completed the handshake. Raises its error if it failed.
      def finish : Nil
        done_writing
        while read
        end
      end

      # Releases the resources of the RPC, cancelling it unless it has completed.
      def close : Nil
        @call.close
      end
    end

    class FlightClient
      # :nodoc:
      def self.data_reader(call : ClientCall, pool : Arrow::MemoryPool) : FlightDataReader
        ClientDataReader.new(call, pool)
      end
    end
  end
end
