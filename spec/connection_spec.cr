require "./support"

private alias Flight = Arrow::Flight
private alias H2 = Arrow::Flight::H2Grpc
private alias Support = FlightSpecSupport

private def echo_service : ScriptedFlightService
  service = ScriptedFlightService.new
  service.action = ->(action : Flight::Action) do
    case action.type
    when "sleep"
      sleep String.new(action.body).to_i.milliseconds
    when "whoami"
      context = Flight::RequestContext.current.not_nil!
      return [Flight::ActionResult.new((context.auth.try(&.principal) || "nobody").to_slice)]
    when "certificate"
      certificate = Flight::RequestContext.current.not_nil!.peer_certificate
      return [Flight::ActionResult.new((certificate.try(&.subject.to_a.last[1]) || "none").to_slice)]
    end
    [Flight::ActionResult.new(action.body)]
  end
  service
end

private def act(client : Flight::FlightClient, type : String, body : String = "x") : String
  String.new(client.do_action(Flight::Action.new(type, body.to_slice))[0].body)
end

# Waits until the peer closes `socket`, returning how long that took, or `nil` after `limit`.
private def closed_after(socket : TCPSocket, limit : Time::Span = 5.seconds) : Time::Span?
  started = Time.instant
  socket.read_timeout = limit
  buffer = Bytes.new(4096)
  while socket.read(buffer) > 0
  end
  Time.instant - started
rescue IO::TimeoutError
  nil
rescue IO::Error
  Time.instant - started.not_nil!
end

describe "Arrow Flight connections" do
  describe "server timeouts" do
    it "drops clients that connect and stay silent or stop in the middle of the preface" do
      with_checked_pool do |pool|
        Support.with_flight(pool, echo_service, handshake_timeout: 100.milliseconds) do |client, server|
          silent = TCPSocket.new("127.0.0.1", server.port)
          partial = TCPSocket.new("127.0.0.1", server.port)
          partial.write(H2::PREFACE[0, 10])
          closed_after(silent).should_not be_nil
          closed_after(partial).should_not be_nil
          act(client, "echo").should eq("x")
          silent.close
          partial.close
        end
      end
    end

    it "limits the TLS handshake as well" do
      with_checked_pool do |pool|
        server = Flight::FlightServer.new(echo_service, pool: pool, tls_context: Support.server_tls, handshake_timeout: 100.milliseconds)
        server.start
        socket = TCPSocket.new("127.0.0.1", server.port)
        closed_after(socket).should_not be_nil
        socket.close
        server.stop
      end
    end

    it "ends requests that are never completed, but not their connection" do
      with_checked_pool do |pool|
        Support.with_flight(pool, echo_service, request_timeout: 80.milliseconds) do |_, server|
          socket = TCPSocket.new("127.0.0.1", server.port)
          socket.read_timeout = 5.seconds
          socket.write(H2::PREFACE)
          H2.write_settings(socket)
          H2.write_frame(socket, H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, 1_u32, H2::Hpack.encode_headers([
            {":method", "POST"}, {":scheme", "http"}, {":path", Flight::PATH_DO_ACTION}, {":authority", "spec"},
          ]))
          status = nil
          decoder = H2::Hpack::Decoder.new
          until status
            frame = H2.read_frame(socket).not_nil!
            status = decoder.decode(frame.payload)["grpc-status"]? if frame.type == H2::FRAME_HEADERS
          end
          status.should eq("4")
          server.connection_count.should eq(2)
          socket.close
        end
      end
    end

    it "closes idle connections, never busy ones, and clients reconnect" do
      with_checked_pool do |pool|
        Support.with_flight(pool, echo_service, idle_timeout: 60.milliseconds) do |client, server|
          act(client, "sleep", "250").should eq("250")
          server.total_connections.should eq(1)
          Support.wait_until { server.connection_count == 0 }.should be_true
          act(client, "echo", "again").should eq("again")
          server.total_connections.should eq(2)
        end
      end
    end

    it "keeps a client that answers keepalive PINGs and drops one that does not" do
      with_checked_pool do |pool|
        Support.with_flight(pool, echo_service, keepalive_interval: 40.milliseconds, keepalive_timeout: 500.milliseconds) do |client, server|
          act(client, "echo").should eq("x")
          mute = TCPSocket.new("127.0.0.1", server.port)
          mute.write(H2::PREFACE)
          H2.write_settings(mute)
          closed_after(mute).should_not be_nil
          mute.close
          sleep 150.milliseconds
          server.connection_count.should eq(1)
          act(client, "echo").should eq("x")
          server.total_connections.should eq(2)
        end
      end
    end

    it "refuses connections beyond max_connections" do
      with_checked_pool do |pool|
        Support.with_flight(pool, echo_service, max_connections: 1) do |client, server|
          act(client, "echo").should eq("x")
          extra = TCPSocket.new("127.0.0.1", server.port)
          closed_after(extra).should_not be_nil
          extra.close
          server.connection_count.should eq(1)
        end
      end
    end

    it "enforces the client's grpc-timeout" do
      with_checked_pool do |pool|
        cancelled = Channel(Exception).new(1)
        service = echo_service
        service.get = ->(_ticket : Flight::Ticket) do
          token = Arrow::Flight::RequestContext.current.not_nil!.cancellation
          begin
            loop { token.check!; sleep 2.milliseconds }
          rescue ex
            cancelled.send(ex)
            raise ex
          end
          Arrow::ArrayBatchStream.new(Support::SCHEMA).as(Arrow::BatchStream)
        end
        Support.with_flight(pool, service) do |client, _|
          error = expect_raises(Flight::RpcError) { client.do_get(Flight::Ticket.new("t"), pool, headers: {"grpc-timeout" => "50m"}) }
          error.code.should eq(4)
          cancelled.receive.should be_a(Arrow::TimeoutError)
        end
      end
    end
  end

  describe "client timeouts" do
    it "gives up on a server that accepts but does not answer the TLS handshake" do
      listener = TCPServer.new("127.0.0.1", 0)
      started = Time.instant
      expect_raises(IO::TimeoutError) do
        Flight::FlightClient.connect("127.0.0.1", listener.local_address.port, tls_context: Support.client_tls, connect_timeout: 100.milliseconds)
      end
      (Time.instant - started).should be < 5.seconds
      listener.close
    end

    it "detects an unresponsive server while an RPC is running, if keepalive is enabled" do
      listener = TCPServer.new("127.0.0.1", 0)
      client = Flight::FlightClient.connect(
        "127.0.0.1", listener.local_address.port, keepalive_interval: 40.milliseconds, keepalive_timeout: 80.milliseconds
      )
      expect_raises(IO::TimeoutError, /keepalive/) { act(client, "echo") }
      client.healthy?.should be_false
      client.close
      listener.close
    end

    it "lets long queries run with keepalive enabled" do
      with_checked_pool do |pool|
        options = {keepalive_interval: 20.milliseconds, keepalive_timeout: 2.seconds}
        Support.with_flight(pool, echo_service, client: options) do |client, _|
          act(client, "sleep", "200").should eq("200")
        end
      end
    end
  end

  describe "reconnecting" do
    it "opens one new connection for all callers after the server went away" do
      with_checked_pool do |pool|
        service = echo_service
        server = Flight::FlightServer.new(service, pool: pool)
        server.start
        client = Flight::FlightClient.connect("127.0.0.1", server.port)
        act(client, "echo").should eq("x")
        port = server.port
        server.stop
        Support.wait_until { !client.healthy? }.should be_true
        server = Flight::FlightServer.new(service, pool: pool, port: port)
        server.start
        done = Channel(String).new
        8.times { |i| spawn { done.send(act(client, "echo", i.to_s)) } }
        Array.new(8) { done.receive }.sort!.should eq(("0".."7").to_a)
        server.total_connections.should eq(1)
        client.healthy?.should be_true
        client.close
        expect_raises(IO::Error) { act(client, "echo") }
        server.stop
      end
    end
  end

  describe "authentication" do
    it "exchanges user name and password for a bearer token" do
      with_checked_pool do |pool|
        authenticator = Flight::BasicAuthenticator.new do |user, password|
          Flight::AuthContext.new(user) if password == "secret"
        end
        Support.with_flight(pool, echo_service, authenticator: authenticator) do |client, _|
          expect_raises(Flight::RpcError) { act(client, "whoami") }.code.should eq(16)
          expect_raises(Flight::RpcError) { client.authenticate_basic_token("ann", "wrong") }.code.should eq(16)
          token = client.authenticate_basic_token("ann", "secret")
          token.should start_with("Bearer ")
          act(client, "whoami").should eq("ann")
          authenticator.logout(token.lchop("Bearer "))
          expect_raises(Flight::RpcError) { act(client, "whoami") }.code.should eq(16)

          client.authenticate("bob", "secret").should_not be_empty
          act(client, "whoami").should eq("bob")
          expect_raises(Flight::RpcError, /Malformed/) do
            client.handshake { |stream| stream.write("\xff\xff".to_slice); stream.done_writing; stream.read }
          end.code.should eq(16)

          basic = "Basic #{Base64.strict_encode("cid:secret")}"
          result = client.do_action(Flight::Action.new("whoami"), headers: {"authorization" => basic})
          String.new(result[0].body).should eq("cid")
        end
      end
    end

    it "expires tokens that are not used" do
      authenticator = Flight::BasicAuthenticator.new(20.milliseconds) { |user, _| Flight::AuthContext.new(user) }
      token = authenticator.login("ann", "x").not_nil!
      authenticator.authenticate({"authorization" => "Bearer #{token}"}).not_nil!.principal.should eq("ann")
      sleep 30.milliseconds
      authenticator.authenticate({"authorization" => "Bearer #{token}"}).should be_nil
    end

    it "lets services run handshakes of their own" do
      with_checked_pool do |pool|
        service = echo_service
        service.shake = ->(stream : Flight::HandshakeStream) do
          while request = stream.read
            stream.write(request.payload.map(&.+(1)))
          end
        end
        Support.with_flight(pool, service) do |client, _|
          client.handshake do |stream|
            stream.write("abc".to_slice)
            stream.read.should eq("bcd".to_slice)
            stream.write("x".to_slice)
            stream.read.should eq("y".to_slice)
          end
        end
      end
    end
  end

  describe "TLS" do
    it "carries parallel traffic in both directions on one connection without corruption" do
      with_checked_pool do |pool|
        service = echo_service
        service.exchange = ->(reader : Flight::FlightDataReader, writer : Flight::FlightDataWriter) do
          while chunk = reader.next_chunk
            chunk.batch.try { |batch| writer.write(batch, chunk.app_metadata) }
            chunk.release
          end
        end
        server_context = Fiber::ExecutionContext::Parallel.new("flight-tls-server", maximum: 4)
        client_context = Fiber::ExecutionContext::Parallel.new("flight-tls-client", maximum: 4)
        server = Flight::FlightServer.new(service, pool: pool, exec_ctx: server_context, tls_context: Support.server_tls)
        server.start
        results = Channel(String?).new
        client_context.spawn do
          client = Flight::FlightClient.connect("127.0.0.1", server.port, tls_context: Support.client_tls)
          finished = Channel(String?).new
          16.times do |worker|
            client_context.spawn do
              error = begin
                exchange = client.do_exchange(Flight::FlightDescriptor.for_command("echo"), pool)
                client_context.spawn do
                  25.times do |i|
                    batch = Support.int_batch(5000, pool, first: worker.to_i64 * 1_000_000 + i)
                    exchange.write(batch, "#{worker}:#{i}".to_slice)
                    batch.release
                  end
                  exchange.done_writing
                end
                25.times do |i|
                  chunk = exchange.reader.next_chunk.not_nil!
                  first = worker.to_i64 * 1_000_000 + i
                  raise "wrong metadata" unless chunk.app_metadata == "#{worker}:#{i}".to_slice
                  raise "wrong data" unless Support.values(chunk.batch.not_nil!) == Array.new(5000) { |k| first + k }
                  chunk.release
                end
                raise "extra data" if exchange.reader.next_chunk
                exchange.close
                nil
              rescue ex
                ex.message || ex.class.name
              end
              finished.send(error)
            end
          end
          16.times { finished.receive.try { |error| results.send(error) } }
          client.close
          results.send(nil)
        end
        results.receive.should be_nil
        server.total_connections.should eq(1)
        server.stop
      end
    end

    it "requires and exposes client certificates with mutual TLS" do
      with_checked_pool do |pool|
        server = Flight::FlightServer.new(echo_service, pool: pool, tls_context: Support.server_tls(mutual: true))
        server.start
        client = Flight::FlightClient.connect("127.0.0.1", server.port, tls_context: Support.client_tls(certificate: true))
        act(client, "certificate").should eq("spec-client")
        client.close

        expect_raises(Exception) do
          anonymous = Flight::FlightClient.connect("127.0.0.1", server.port, tls_context: Support.client_tls, reconnect: false)
          begin
            act(anonymous, "echo")
          ensure
            anonymous.close
          end
        end
        server.stop
      end
    end

    it "rejects servers whose certificate is for another host or authority" do
      with_checked_pool do |pool|
        # Only Linux routes all of 127.0.0.0/8 to the loopback interface
        host = {{ flag?(:linux) ? "0.0.0.0" : "127.0.0.1" }}
        server = Flight::FlightServer.new(echo_service, host: host, pool: pool, tls_context: Support.server_tls)
        server.start
        expect_raises(OpenSSL::SSL::Error) { Flight::FlightClient.connect("127.0.0.2", server.port, tls_context: Support.client_tls) } if {{ flag?(:linux) }}
        expect_raises(OpenSSL::SSL::Error) do
          Flight::FlightClient.connect("127.0.0.1", server.port, tls_context: Support.client_tls, tls_hostname: "db.example.com")
        end
        expect_raises(OpenSSL::SSL::Error) do
          Flight::FlightClient.connect("127.0.0.1", server.port, tls_context: OpenSSL::SSL::Context::Client.new)
        end
        Flight::FlightClient.connect("localhost", server.port, tls_context: Support.client_tls).close
        server.stop
      end
    end

    it "takes certificates and keys from memory" do
      with_checked_pool do |pool|
        server = Flight::FlightServer.new(echo_service, pool: pool, tls_context: Support.server_tls(mutual: true))
        server.start
        pem = ->(name : String) { File.read("#{Support.certificates}/#{name}") }
        roots, chain, key = pem.call("ca.crt"), pem.call("client.crt"), pem.call("client.key")
        connect = ->(tls : OpenSSL::SSL::Context::Client, hostname : String?) do
          client = Flight::FlightClient.connect("127.0.0.1", server.port, tls_context: tls, tls_hostname: hostname, authority: "db.example.com")
          begin
            act(client, "echo")
          ensure
            client.close
          end
        end

        identified = Flight::TlsContext.client(roots, chain + roots, key)
        connect.call(identified, "localhost")
        expect_raises(OpenSSL::SSL::Error, "verify") { connect.call(identified, "db.example.com") }
        expect_raises(OpenSSL::SSL::Error, "verify") { connect.call(Flight::TlsContext.client(chain, chain, key), nil) }
        connect.call(Flight::TlsContext.client(certificate_chain: chain, private_key: key, verify: false), "db.example.com")

        expect_raises(ArgumentError, "requires both") { Flight::TlsContext.client(certificate_chain: chain) }
        expect_raises(OpenSSL::Error, "certificate") { Flight::TlsContext.client(roots[0, 200]) }
        expect_raises(OpenSSL::Error, "certificate") { Flight::TlsContext.client(roots + roots[0, 200]) }
        expect_raises(OpenSSL::Error, "private key") { Flight::TlsContext.client(certificate_chain: chain, private_key: chain) }
        expect_raises(OpenSSL::Error) { Flight::TlsContext.client(certificate_chain: chain, private_key: pem.call("ca.key")) }
        server.stop
      end
    end
  end

  describe "endpoints" do
    it "follows locations, falls back to the next one, and reuses connections" do
      with_checked_pool do |pool|
        services = Array.new(2) do |i|
          service = echo_service
          service.get = ->(ticket : Flight::Ticket) do
            raise ArgumentError.new("moved") if ticket.ticket == "only-1".to_slice && i == 0
            Arrow::ArrayBatchStream.new(Support::SCHEMA, [Support.int_batch(i + 1, pool)]).as(Arrow::BatchStream)
          end
          service
        end
        Support.with_flight(pool, services[0]) do |origin, first|
          Support.with_flight(pool, services[1]) do |_, second|
            clients = Flight::FlightClientPool.new
            endpoints = Flight::EndpointClient.new(origin, clients)
            fetch = ->(ticket : String, locations : Array(String)) do
              endpoint = Flight::FlightEndpoint.new(Flight::Ticket.new(ticket), locations.map { |uri| Flight::Location.new(uri) })
              stream = endpoints.do_get(endpoint, pool)
              rows = 0
              while batch = stream.next_batch
                rows += batch.row_count
                batch.release
              end
              rows
            end
            dead = TCPServer.new("127.0.0.1", 0)
            dead_uri = "grpc://127.0.0.1:#{dead.local_address.port}"
            dead.close

            fetch.call("t", [] of String).should eq(1)
            fetch.call("t", ["arrow-flight-reuse-connection://?"]).should eq(1)
            fetch.call("t", [second.uri]).should eq(2)
            fetch.call("t", [dead_uri, "unix:///nowhere", second.uri]).should eq(2)
            fetch.call("only-1", [first.uri, second.uri]).should eq(2)
            expect_raises(Flight::RpcError, /moved/) { fetch.call("only-1", [first.uri, dead_uri]) }
            # Unreachable locations leave the server that named them
            fetch.call("t", [dead_uri]).should eq(1)
            strict = Flight::EndpointClient.new(origin, clients, fallback_to_origin: false)
            expect_raises(IO::Error) { strict.do_get(Flight::FlightEndpoint.new(Flight::Ticket.new("t"), [Flight::Location.new(dead_uri)]), pool) }
            clients.connection_count("127.0.0.1", second.port).should eq(1)
            clients.active_stream_count.should eq(0)
            clients.close
          end
        end
      end
    end

    it "carries credentials to other servers, but not from TLS to plaintext" do
      with_checked_pool do |pool|
        login = Flight::BasicAuthenticator.new { |user, _| Flight::AuthContext.new(user) }
        service = echo_service
        service.get = ->(_ticket : Flight::Ticket) do
          Flight::RequestContext.current.not_nil!.auth.not_nil!.principal.should eq("ann")
          Arrow::ArrayBatchStream.new(Support::SCHEMA, [Support.int_batch(7, pool)]).as(Arrow::BatchStream)
        end
        first = Flight::FlightServer.new(echo_service, pool: pool, tls_context: Support.server_tls, authenticator: login)
        secure = Flight::FlightServer.new(service, pool: pool, tls_context: Support.server_tls, authenticator: login)
        plain = Flight::FlightServer.new(service, pool: pool, authenticator: login)
        {first, secure, plain}.each(&.start)
        origin = Flight::FlightClient.connect("127.0.0.1", first.port, tls_context: Support.client_tls)
        origin.authenticate_basic_token("ann", "x")
        endpoints = Flight::EndpointClient.new(origin, fallback_to_origin: false)

        stream = endpoints.do_get(Flight::FlightEndpoint.new(Flight::Ticket.new("t"), [Flight::Location.new(secure.uri)]), pool)
        stream.next_batch.not_nil!.release
        stream.close
        expect_raises(Arrow::Error, /does not use TLS/) do
          endpoints.do_get(Flight::FlightEndpoint.new(Flight::Ticket.new("t"), [Flight::Location.new(plain.uri)]), pool)
        end
        plain.total_connections.should eq(0)
        endpoints.close
        origin.close
        {first, secure, plain}.each(&.stop)
      end
    end

    it "leaves the credentials for other servers to a pool of the caller" do
      with_checked_pool do |pool|
        login = Flight::BasicAuthenticator.new { |user, _| Flight::AuthContext.new(user) }
        seen = [] of String?
        service = echo_service
        service.get = ->(_ticket : Flight::Ticket) do
          seen << Flight::RequestContext.current.not_nil!.headers["authorization"]?
          Arrow::ArrayBatchStream.new(Support::SCHEMA).as(Arrow::BatchStream)
        end
        first = Flight::FlightServer.new(echo_service, pool: pool, authenticator: login)
        second = Flight::FlightServer.new(service, pool: pool)
        {first, second}.each(&.start)
        origin = Flight::FlightClient.connect("127.0.0.1", first.port)
        origin.authenticate_basic_token("ann", "x")
        endpoint = Flight::FlightEndpoint.new(Flight::Ticket.new("t"), [Flight::Location.new(second.uri)])
        {nil, "mine"}.each do |token|
          clients = Flight::FlightClientPool.new(auth_token: token)
          Flight::EndpointClient.new(origin, clients).do_get(endpoint, pool).close
          clients.close
        end
        seen.should eq([nil, "Bearer mine"])
        origin.close
        {first, second}.each(&.stop)
      end
    end

    it "explains failures of expired endpoints" do
      with_checked_pool do |pool|
        Support.with_flight(pool, ScriptedFlightService.new) do |client, _|
          endpoint = Flight::FlightEndpoint.new(Flight::Ticket.new("t"), expiration_time: Time.utc - 1.minute)
          endpoints = Flight::EndpointClient.new(client)
          expect_raises(Flight::RpcError, /expired at/) { endpoints.do_get(endpoint, pool) }
        end
      end
    end
  end

  describe "FlightClientPool" do
    it "counts a stream once, however often it is closed" do
      with_checked_pool do |pool|
        service = echo_service
        service.get = ->(_ticket : Flight::Ticket) { Arrow::ArrayBatchStream.new(Support::SCHEMA).as(Arrow::BatchStream) }
        Support.with_flight(pool, service) do |_, server|
          clients = Flight::FlightClientPool.new
          held = clients.do_get("127.0.0.1", server.port, Flight::Ticket.new("t"), pool)
          other = clients.do_get("127.0.0.1", server.port, Flight::Ticket.new("t"), pool)
          clients.active_stream_count.should eq(2)
          other.next_batch.should be_nil
          3.times { other.close }
          clients.active_stream_count.should eq(1)
          held.close
          clients.active_stream_count.should eq(0)
          clients.close
        end
      end
    end
  end

  describe "long-running queries" do
    it "polls, cancels and renews" do
      with_checked_pool do |pool|
        service = echo_service
        polls = 0
        service.poll = ->(descriptor : Flight::FlightDescriptor) do
          polls += 1
          info = Flight::FlightInfo.new(Bytes.empty, descriptor)
          if polls < 3
            Flight::PollInfo.new(info, Flight::FlightDescriptor.for_command("poll-#{polls}"), progress: polls / 3, expiration_time: Time.utc(2030, 1, 1))
          else
            Flight::PollInfo.new(info, progress: 1.0)
          end
        end
        service.action = ->(action : Flight::Action) do
          case action.type
          when "CancelFlightInfo"
            request = Flight::CancelFlightInfoRequest.from_proto(action.body)
            request.info.not_nil!.schema_bytes.should eq("q".to_slice)
            [Flight::ActionResult.new(Flight::CancelFlightInfoResult.new(Flight::CancelStatus::Cancelling).to_proto)]
          else
            endpoint = Flight::RenewFlightEndpointRequest.from_proto(action.body).endpoint
            [Flight::ActionResult.new(Flight::FlightEndpoint.new(endpoint.ticket, expiration_time: Time.utc(2040, 1, 1)).to_proto)]
          end
        end
        Support.with_flight(pool, service) do |client, _|
          descriptor = Flight::FlightDescriptor.for_command("query")
          commands = [] of String
          loop do
            poll = client.poll_flight_info(descriptor)
            commands << String.new(descriptor.cmd)
            break if poll.complete?
            poll.expiration_time.should eq(Time.utc(2030, 1, 1))
            descriptor = poll.descriptor.not_nil!
          end
          commands.should eq(["query", "poll-1", "poll-2"])

          info = Flight::FlightInfo.new("q".to_slice, descriptor)
          client.cancel_flight_info(info).cancelling?.should be_true
          renewed = client.renew_flight_endpoint(Flight::FlightEndpoint.new(Flight::Ticket.new("t"), expiration_time: Time.utc(2020, 1, 1)))
          renewed.expiration_time.should eq(Time.utc(2040, 1, 1))
          renewed.expired?.should be_false
        end
      end
    end
  end
end
