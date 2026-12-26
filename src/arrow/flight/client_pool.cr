require "openssl"
require "sync"
require "./client"

module Arrow
  module Flight
    # Thread-safe per-endpoint HTTP/2 multiplexed connection pool for `FlightClient`.
    #
    # Shares persistent HTTP/2 connections per `(host, port)` across up to
    # `max_streams_per_conn` concurrent RPCs (tracking `active_streams` atomically
    # per pooled connection), opening additional TCP connections only when all
    # existing connections for that endpoint are at `max_streams_per_conn` (up to
    # `max_per_endpoint`), and idle eviction after `idle_timeout`. An RPC that the server certainly
    # did not process, e.g. because it was just closing an idle connection, is repeated once on
    # another connection.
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

      private record Target, host : String, port : Int32, tls : Bool

      private class PooledConnection
        getter client : FlightClient
        @active_streams : Atomic(Int32)
        property last_used : Time::Instant
        property evicted : Bool = false
        # Gets no new RPCs, and is closed once those it has are done.
        property retired : Bool = false

        def initialize(
          @client : FlightClient,
          initial_streams : Int32 = 0,
          @last_used : Time::Instant = Time.instant,
        )
          @active_streams = Atomic(Int32).new(initial_streams)
        end

        # Number of RPCs using this connection.
        def active_streams : Int32
          @active_streams.get
        end

        def begin_stream : Nil
          @active_streams.add(1)
        end

        def end_stream : Nil
          @active_streams.sub(1)
        end
      end

      # The use of a pooled connection by one RPC. Ends exactly once, however often it is told to.
      private class Lease
        getter target : Target
        getter entry : PooledConnection
        # The connection existed before this RPC, so the server may have closed it meanwhile.
        getter? reused : Bool
        @ended = Atomic(Bool).new(false)

        def initialize(@target : Target, @entry : PooledConnection, @reused : Bool)
        end

        # Returns `true` on the first call.
        def end : Bool
          !@ended.swap(true)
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
      # Maximum permitted compressed gRPC message size in bytes.
      getter max_message_bytes : Int32
      # Maximum permitted decompressed gRPC message size in bytes.
      getter max_decompressed_bytes : Int32
      # Optional bound on the received message bytes held in memory per connection.
      getter max_connection_bytes : Int64?
      # Size above which outgoing record batches are split into several messages (`nil`: never).
      getter max_batch_bytes : Int32?
      # How outgoing batches are encoded, see `FlightClient.connect`.
      getter ipc_options : Arrow::IPC::WriteOptions
      # Maximum HTTP/2 frame payload size in bytes.
      getter max_frame_size : UInt32
      # Initial HTTP/2 per-stream flow-control window size in bytes.
      getter initial_window : UInt32
      # Optional limit on establishing a connection, see `FlightClient.connect`.
      getter connect_timeout : Time::Span?
      # Optional interval of HTTP/2 PINGs to a silent server, see `FlightClient.connect`.
      getter keepalive_interval : Time::Span?
      # Time a server has to answer such a PING.
      getter keepalive_timeout : Time::Span

      @mutex = Sync::Mutex.new
      @conns = {} of Target => Array(PooledConnection)
      @dial_mutexes = {} of Target => Sync::Mutex
      @failed_dial_until = {} of Target => Time::Instant
      @closed = Atomic(Bool).new(false)

      # Creates a `FlightClientPool`. Apart from the pool's own limits, the options are those of
      # `FlightClient.connect` and apply to every pooled connection.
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
        @max_message_bytes : Int32 = H2Grpc::DEFAULT_MAX_MESSAGE_BYTES,
        @max_decompressed_bytes : Int32 = H2Grpc::DEFAULT_MAX_DECOMPRESSED_BYTES,
        @max_connection_bytes : Int64? = nil,
        @max_batch_bytes : Int32? = H2Grpc::DEFAULT_MAX_BATCH_BYTES,
        @ipc_options : Arrow::IPC::WriteOptions = Arrow::IPC::WriteOptions.new,
        @initial_window : UInt32 = H2Grpc::DEFAULT_LOCAL_WINDOW,
        @max_frame_size : UInt32 = H2Grpc::DEFAULT_MAX_FRAME_SIZE,
        @connect_timeout : Time::Span? = nil,
        @keepalive_interval : Time::Span? = nil,
        @keepalive_timeout : Time::Span = 60.seconds,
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
        acquire(target(host, port)).entry.client
      end

      # Releases a previously checked-out stream slot on `client` back to the pool
      # (or closes `client` if unhealthy, pool is closed, or endpoint bucket is full).
      def checkin(host : String, port : Int32, client : FlightClient) : Nil
        key = target(host, port)
        matched : PooledConnection? = nil
        to_close : FlightClient? = nil

        @mutex.synchronize do
          matched = @conns[key]?.try(&.find { |e| e.client.same?(client) })
          unless matched
            list = @conns[key]? || [] of PooledConnection
            if @closed.get || !client.healthy? || list.size >= @max_per_endpoint
              to_close = client
            else
              list << PooledConnection.new(client, initial_streams: 0, last_used: Time.instant)
              @conns[key] = list
            end
          end
        end

        if entry = matched
          release(Lease.new(key, entry, true))
        elsif c = to_close
          c.close
        end
      end

      # Executes `block` over a multiplexed pooled `FlightClient`.
      #
      # If the server did not process any RPC of the block, because it was closing the connection
      # that the pool reused, the block is repeated once with another connection. If it may have
      # processed one before the connection was lost, the error is raised instead: repeating it
      # could insert the same data twice. Only the RPCs the block itself makes are considered, not
      # those of fibers it spawns. A block that uploads a stream made outside of it is not repeated
      # successfully: the stream is used up by then, and the error is raised again.
      #
      # `tls` overrides whether the connection uses TLS, which by default depends on
      # `#tls_context`.
      def with_client(host : String, port : Int32, tls : Bool? = nil, &block : FlightClient -> T) : T forall T
        with_lease(target(host, port, tls)) do |lease|
          result = yield lease.entry.client
          release(lease)
          result
        end
      end

      # Opens a streaming `do_get` multiplexed over a shared pooled HTTP/2 client
      # and atomically decrements `active_streams` when the returned `Arrow::BatchStream`
      # finishes or closes.
      def do_get_stream(
        host : String,
        port : Int32,
        ticket : Ticket,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        headers : Hash(String, String)? = nil,
        known_schema : Arrow::Schema? = nil,
        tls : Bool? = nil,
      ) : FlightDataReader
        do_get(host, port, ticket, pool, headers: headers, known_schema: known_schema, tls: tls)
      end

      # Executes `DoGet` for `ticket` and returns an incremental `Arrow::BatchStream`.
      def do_get(
        host : String,
        port : Int32,
        ticket : Ticket,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        headers : Hash(String, String)? = nil,
        known_schema : Arrow::Schema? = nil,
        tls : Bool? = nil,
      ) : FlightDataReader
        with_lease(target(host, port, tls)) do |lease|
          # The connection is in use until the stream has ended
          lease.entry.client.do_get(
            ticket, pool, headers: headers, known_schema: known_schema, on_close: -> { release(lease); nil }
          )
        end
      end

      # Evicts all idle (`active_streams == 0`) connections that have exceeded
      # `idle_timeout` and any unhealthy connections across all endpoints.
      def evict_idle : Int32
        evicted = [] of FlightClient
        @mutex.synchronize do
          @conns.each_value { |list| reject_stale_locked(list, evicted) }
          @conns.reject! { |_, list| list.empty? }
        end
        evicted.each(&.close)
        evicted.size
      end

      # Number of healthy pooled connections currently idle (`active_streams == 0`).
      def idle_count(host : String? = nil, port : Int32? = nil) : Int32
        sum_entries(host, port) { |e| e.client.healthy? && e.active_streams == 0 ? 1 : 0 }
      end

      # Total number of healthy pooled TCP/HTTP2 connections (active + idle).
      def connection_count(host : String? = nil, port : Int32? = nil) : Int32
        sum_entries(host, port) { |e| e.client.healthy? ? 1 : 0 }
      end

      # Total number of currently in-flight multiplexed RPC streams across pooled connections.
      def active_stream_count(host : String? = nil, port : Int32? = nil) : Int32
        sum_entries(host, port, &.active_streams)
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

      # Leaves out credentials.
      def inspect(io : IO) : Nil
        io << "#<" << self.class << ' ' << connection_count << " connections>"
      end

      # :ditto:
      def pretty_print(pp : PrettyPrint) : Nil
        pp.text(inspect)
      end

      private def target(host : String, port : Int32, tls : Bool? = nil) : Target
        Target.new(host, port, tls.nil? ? !@tls_context.nil? : tls)
      end

      private def sum_entries(host : String?, port : Int32?, & : PooledConnection -> Int32) : Int32
        @mutex.synchronize do
          @conns.sum(0) do |key, list|
            next 0 if host && port && !(key.host == host && key.port == port)
            list.sum(0) { |entry| yield entry }
          end
        end
      end

      # Yields a lease that the block must end if it succeeds. If the block fails, ends it, and
      # repeats the block once on a new connection if a reused one turned out to be broken.
      private def with_lease(key : Target, & : Lease -> T) : T forall T
        lease = acquire(key)
        attempt = 0
        guard = RetryGuard.new
        loop do
          attempt += 1
          guard.restart
          begin
            return guard.watch { yield lease }
          rescue ex
            client = lease.entry.client
            timed_out = ex.is_a?(IO::TimeoutError)
            broken = !client.healthy? || (!timed_out && (ex.is_a?(IO::Error) || ex.is_a?(OpenSSL::SSL::Error)))
            if timed_out && @dial_failure_backoff > Time::Span.zero && client.silent_for?(@read_timeout)
              # Not just a slow query: the server says nothing at all
              record_dial_failure(key)
              broken = true
            end
            broken ? evict_broken(lease) : release(lease)
            raise ex if attempt > 1 || !lease.reused? || @closed.get
            raise ex unless ex.is_a?(FlightClient::RefusedError) && guard.unprocessed?
          end
          lease = dial(key)
        end
      end

      private def acquire(key : Target) : Lease
        raise Error.new("FlightClientPool is closed") if @closed.get
        # Fast path: pick a healthy connection with available stream capacity.
        pick_available(key) || dial(key)
      end

      # Single-flight per-endpoint dial: avoids opening N TCP sockets when N
      # concurrent fibers hit a cold endpoint simultaneously.
      private def dial(key : Target) : Lease
        dial_mutex = @mutex.synchronize { @dial_mutexes[key] ||= Sync::Mutex.new }
        dial_mutex.synchronize do
          raise Error.new("FlightClientPool is closed") if @closed.get
          pick_available(key) || Lease.new(key, open_connection(key), false)
        end
      end

      private def record_dial_failure(key : Target) : Nil
        return unless @dial_failure_backoff > Time::Span.zero
        @mutex.synchronize { @failed_dial_until[key] = Time.instant + @dial_failure_backoff }
      end

      private def check_dial_backoff!(key : Target) : Nil
        return unless @dial_failure_backoff > Time::Span.zero
        blocked = @mutex.synchronize do
          next false unless until_t = @failed_dial_until[key]?
          next true if Time.instant < until_t
          @failed_dial_until.delete(key)
          false
        end
        raise IO::Error.new("Flight endpoint #{key.host}:#{key.port} in dial-failure backoff") if blocked
      end

      private def open_connection(key : Target) : PooledConnection
        check_dial_backoff!(key)
        client = begin
          connect(key)
        rescue ex
          record_dial_failure(key)
          raise ex
        end
        entry = PooledConnection.new(client, initial_streams: 1)
        added = @mutex.synchronize do
          @failed_dial_until.delete(key)
          next false if @closed.get
          (@conns[key] ||= [] of PooledConnection) << entry
          true
        end
        unless added
          client.close
          raise Error.new("FlightClientPool is closed")
        end
        entry
      end

      # Selects the least-loaded healthy connection below `max_streams_per_conn` (or any
      # least-loaded healthy connection when already at `max_per_endpoint`).
      private def pick_available(key : Target) : Lease?
        stale = [] of FlightClient
        chosen = @mutex.synchronize do
          next nil unless list = @conns[key]?
          reject_stale_locked(list, stale)
          if list.empty?
            @conns.delete(key)
            next nil
          end
          best = list.min_by(&.active_streams)
          next nil if best.active_streams >= @max_streams_per_conn && list.size < @max_per_endpoint
          best.begin_stream
          best.last_used = Time.instant
          best
        end
        stale.each(&.close)
        chosen ? Lease.new(key, chosen, true) : nil
      end

      # Must be called with `@mutex` held. The caller closes what is added to `stale`.
      private def reject_stale_locked(list : Array(PooledConnection), stale : Array(FlightClient)) : Nil
        now = Time.instant
        list.reject! do |entry|
          idle = entry.active_streams <= 0 && (now - entry.last_used) >= @idle_timeout
          next false if entry.client.healthy? && !idle
          # A connection the server is shutting down still serves its active streams
          next false if entry.client.healthy? == false && entry.active_streams > 0 && !entry.client.closed?
          entry.evicted = true
          stale << entry.client
          true
        end
      end

      private def release(lease : Lease) : Nil
        return unless lease.end
        entry = lease.entry
        entry.end_stream
        close = @mutex.synchronize do
          entry.last_used = Time.instant
          next false if !@closed.get && entry.client.healthy? && !entry.retired
          # Other RPCs may still be running on a connection that is shutting down
          next false if entry.active_streams > 0 && !entry.client.closed?
          remove_locked(lease)
        end
        entry.client.close if close
      end

      private def evict_broken(lease : Lease) : Nil
        lease.entry.end_stream if lease.end
        entry = lease.entry
        close = @mutex.synchronize do
          if entry.active_streams > 0 && !entry.client.closed?
            # Other RPCs are still running on it; the last one closes it
            entry.retired = true
            forget_locked(lease)
            next false
          end
          remove_locked(lease)
        end
        entry.client.close if close
      end

      private def forget_locked(lease : Lease) : Nil
        if list = @conns[lease.target]?
          list.reject!(&.same?(lease.entry))
          @conns.delete(lease.target) if list.empty?
        end
      end

      # Must be called with `@mutex` held. Returns `true` if the caller has to close the client.
      private def remove_locked(lease : Lease) : Bool
        forget_locked(lease)
        return false if lease.entry.evicted
        lease.entry.evicted = true
      end

      private def connect(key : Target) : FlightClient
        tls_context = nil
        if key.tls
          tls_context = @tls_context || begin
            context = OpenSSL::SSL::Context::Client.new
            FlightClient.configure_tls_alpn(context)
            context
          end
        end
        FlightClient.connect(
          key.host,
          key.port,
          tls_context: tls_context,
          auth_token: @auth_token,
          headers: @headers,
          read_timeout: @read_timeout,
          write_timeout: @write_timeout,
          compression: @compression,
          max_message_bytes: @max_message_bytes,
          max_decompressed_bytes: @max_decompressed_bytes,
          initial_window: @initial_window,
          max_frame_size: @max_frame_size,
          configure_alpn: false,
          connect_timeout: @connect_timeout,
          keepalive_interval: @keepalive_interval,
          keepalive_timeout: @keepalive_timeout,
          max_connection_bytes: @max_connection_bytes,
          max_batch_bytes: @max_batch_bytes,
          ipc_options: @ipc_options,
          reconnect: false,
        )
      end
    end
  end
end
