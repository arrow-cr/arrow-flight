require "openssl"
require "./client"
require "./client_pool"

module Arrow
  module Flight
    # Fetches the endpoints of a `FlightInfo` from the servers they name.
    #
    # An endpoint without locations, or with `Location::REUSE_CONNECTION`, is fetched over the
    # connection the `FlightInfo` came from. Other locations are tried in order, over pooled
    # connections, until one of them delivers. If none can be reached, the server that named them
    # is asked itself: addresses often are only valid inside the server's network.
    #
    # ```
    # endpoints = Arrow::Flight::EndpointClient.new(client)
    # info.endpoints.each do |endpoint|
    #   stream = endpoints.do_get(endpoint)
    #   stream.each_batch(&.release)
    # end
    # endpoints.close
    # ```
    class EndpointClient
      # Time during which an unreachable location is not tried again.
      private DIAL_FAILURE_BACKOFF = 30.seconds

      # Client the `FlightInfo` came from.
      getter origin : FlightClient

      @pool_mutex = Sync::Mutex.new
      @owns_pool = false

      # Creates an `EndpointClient`. Without `pool`, connections to other servers use the options
      # and credentials of `origin`, as other Flight clients do: the server that names a location
      # is trusted with them. Pass a `pool` with credentials of its own, or without any, if it is not.
      #
      # Locations without TLS are not used if `origin` uses it, as that would expose credentials
      # and data, unless `allow_insecure_locations` permits it.
      def initialize(
        @origin : FlightClient,
        @pool : FlightClientPool? = nil,
        @allow_insecure_locations : Bool = false,
        @fallback_to_origin : Bool = true,
      )
      end

      # Connections to other servers.
      def pool : FlightClientPool
        @pool_mutex.synchronize do
          @pool ||= begin
            @owns_pool = true
            FlightClientPool.new(
              tls_context: @origin.tls_context,
              auth_token: @origin.auth_token,
              headers: @origin.headers,
              read_timeout: @origin.read_timeout,
              write_timeout: @origin.write_timeout,
              compression: @origin.compression,
              max_message_bytes: @origin.max_message_bytes,
              max_decompressed_bytes: @origin.max_decompressed_bytes,
              max_connection_bytes: @origin.max_connection_bytes,
              max_batch_bytes: @origin.max_batch_bytes,
              ipc_options: @origin.ipc_options,
              initial_window: @origin.initial_window,
              max_frame_size: @origin.max_frame_size,
              keepalive_interval: @origin.keepalive_interval,
              keepalive_timeout: @origin.keepalive_timeout,
              dial_failure_backoff: DIAL_FAILURE_BACKOFF,
            )
          end
        end
      end

      # Closes the connections to other servers, unless they belong to a pool passed to
      # `#initialize`. `#origin` stays open.
      def close : Nil
        owned = @pool_mutex.synchronize { @owns_pool ? @pool : nil }
        owned.try(&.close)
      end

      # Executes `DoGet` for `endpoint` at the first of its locations that answers.
      #
      # Raises the error of a location that was reached, or else of the last one tried, if none
      # delivers.
      def do_get(
        endpoint : FlightEndpoint,
        memory_pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        headers : Hash(String, String)? = nil,
        known_schema : Arrow::Schema? = nil,
      ) : FlightDataReader
        failure : Exception? = nil
        endpoint.locations.each do |location|
          begin
            return do_get_at(location, endpoint.ticket, memory_pool, headers, known_schema)
          rescue ex : MemoryLimitError | CancelledError
            # Other locations would fail as well
            raise ex
          rescue ex : Error | IO::Error | OpenSSL::Error
            # Prefer an answer of a server over a location that could not be used
            failure = ex unless failure.is_a?(RpcError) && !ex.is_a?(RpcError)
          end
        end

        if failure && (!@fallback_to_origin || failure.is_a?(RpcError))
          raise explain(failure, endpoint)
        end
        begin
          @origin.do_get(endpoint.ticket, memory_pool, headers: headers, known_schema: known_schema)
        rescue ex : RpcError
          raise explain(failure || ex, endpoint)
        end
      end

      private def do_get_at(
        location : Location,
        ticket : Ticket,
        memory_pool : Arrow::MemoryPool,
        headers : Hash(String, String)?,
        known_schema : Arrow::Schema?,
      ) : FlightDataReader
        if location.reuse_connection?
          return @origin.do_get(ticket, memory_pool, headers: headers, known_schema: known_schema)
        end
        host, port, tls = location.endpoint? ||
                          raise UnsupportedError.new("Flight location #{location.uri.inspect} is not supported")
        if @origin.connected_to?(host, port, tls)
          return @origin.do_get(ticket, memory_pool, headers: headers, known_schema: known_schema)
        end
        if @origin.tls_context && !tls && !@allow_insecure_locations
          raise Error.new("Flight location #{location.uri.inspect} does not use TLS, unlike the server that named it")
        end
        clients = pool
        # A pool of the caller has credentials of its own
        if @owns_pool && !(credentials = @origin.credentials).empty?
          headers = headers ? credentials.merge(headers) : credentials
        end
        clients.do_get(host, port, ticket, memory_pool, headers: headers, known_schema: known_schema, tls: tls)
      end

      # A server's answer to an expired ticket rarely tells the reason.
      private def explain(failure : Exception, endpoint : FlightEndpoint) : Exception
        return failure unless failure.is_a?(RpcError) && endpoint.expired?
        RpcError.new(PATH_DO_GET, failure.code, "#{failure.details} (the endpoint expired at #{endpoint.expiration_time})")
      end
    end
  end
end
