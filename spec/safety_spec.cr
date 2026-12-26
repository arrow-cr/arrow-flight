require "./raw_peer"
require "./support"

private alias Flight = Arrow::Flight
private alias H2 = Arrow::Flight::H2Grpc
private alias Support = FlightSpecSupport

private def echo_service : ScriptedFlightService
  service = ScriptedFlightService.new
  service.action = ->(action : Flight::Action) { [Flight::ActionResult.new(action.body)] }
  service
end

private def echo(client : Flight::FlightClient, text : String = "x") : String
  String.new(client.do_action(Flight::Action.new("echo", text.to_slice))[0].body)
end

# Listener that treats each connection as the next of `handlers` says, after the HTTP/2 preface.
private def with_scripted_server(*handlers : TCPSocket ->, preface : Bool = true, &)
  listener = TCPServer.new("127.0.0.1", 0)
  list = handlers.to_a
  spawn do
    while (handler = list.shift?) && (socket = listener.accept?)
      spawn_handler(socket, handler, preface)
    end
  end
  begin
    yield listener.local_address.port
  ensure
    listener.close
  end
end

private def spawn_handler(socket : TCPSocket, handler : TCPSocket ->, preface : Bool)
  spawn do
    if preface
      socket.read_fully(Bytes.new(H2::PREFACE.size))
      H2.write_settings(socket)
    end
    handler.call(socket)
  rescue IO::Error
  ensure
    socket.close
  end
end

private def await_request(socket : TCPSocket) : UInt32
  while frame = H2.read_frame(socket)
    return frame.stream_id if frame.stream_id != 0_u32 && frame.end_stream?
  end
  raise IO::EOFError.new
end

private def respond(socket : TCPSocket, stream_id : UInt32, message : Bytes) : Nil
  H2.write_frame(socket, H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, stream_id, H2::Hpack.encode_headers([{":status", "200"}]))
  H2.write_grpc_message(socket, stream_id, message)
  H2.write_frame(socket, H2::FRAME_HEADERS, H2::FLAG_END_HEADERS | H2::FLAG_END_STREAM, stream_id, H2::Hpack.encode_headers([{"grpc-status", "0"}]))
end

describe "Arrow Flight safety" do
  describe "FlightClientPool" do
    it "never repeats what the server may have done already" do
      requests = 0
      result = Flight::ActionResult.new("ok".to_slice).to_proto
      # Answers one call, then reads the next one and disappears
      crash = ->(socket : TCPSocket) do
        requests += 1
        respond(socket, await_request(socket), result)
        await_request(socket)
        requests += 1
        nil
      end
      with_scripted_server(crash, crash) do |port|
        pool = Flight::FlightClientPool.new
        begin
          insert = Flight::Action.new("insert")
          pool.with_client("127.0.0.1", port, &.do_action(insert)).size.should eq(1)
          expect_raises(IO::Error) { pool.with_client("127.0.0.1", port, &.do_action(insert)) }
          requests.should eq(2)
        ensure
          pool.close
        end
      end
    end

    it "repeats a block whose RPCs were all refused, but not one that got further" do
      requests = 0
      result = Flight::ActionResult.new("ok".to_slice).to_proto
      # Refuses the calls after the first `served` with a GOAWAY
      closing = ->(served : Int32) do
        ->(socket : TCPSocket) do
          last = 0_u32
          served.times do
            last = await_request(socket)
            requests += 1
            respond(socket, last, result)
          end
          await_request(socket)
          H2.write_goaway(socket, last, H2::ERR_NO_ERROR)
          sleep 100.milliseconds
          nil
        end
      end
      with_scripted_server(closing.call(1), closing.call(2), closing.call(9)) do |port|
        pool = Flight::FlightClientPool.new
        begin
          insert = Flight::Action.new("insert")
          pool.with_client("127.0.0.1", port, &.do_action(insert))
          pool.with_client("127.0.0.1", port, &.do_action(insert)).size.should eq(1)
          requests.should eq(2)
          expect_raises(IO::Error) do
            pool.with_client("127.0.0.1", port) do |client|
              client.do_action(insert)
              client.do_action(insert)
            end
          end
          requests.should eq(3)
          pool.with_client("127.0.0.1", port, &.do_action(insert)).size.should eq(1)
        ensure
          pool.close
        end
      end
    end

    it "keeps the connection open for other RPCs when one of them times out" do
      with_checked_pool do |pool|
        service = echo_service
        service.action = ->(action : Flight::Action) do
          sleep String.new(action.body).to_i.milliseconds
          [Flight::ActionResult.new(action.body)]
        end
        Support.with_flight(pool, service) do |_client, server|
          clients = Flight::FlightClientPool.new(read_timeout: 1.second, dial_failure_backoff: 10.seconds, max_per_endpoint: 1)
          begin
            results = Channel(String | Exception).new
            spawn do
              results.send(clients.with_client("127.0.0.1", server.port) { |client| String.new(client.do_action(Flight::Action.new("sleep", "600".to_slice))[0].body) })
            rescue ex
              results.send(ex)
            end
            spawn do
              sleep 500.milliseconds
              results.send(clients.with_client("127.0.0.1", server.port) { |client| String.new(client.do_action(Flight::Action.new("sleep", "700".to_slice))[0].body) })
            rescue ex
              results.send(ex)
            end
            expect_raises(IO::TimeoutError) do
              clients.with_client("127.0.0.1", server.port, &.do_action(Flight::Action.new("sleep", "3000".to_slice)))
            end
            2.times { results.receive.should be_a(String) }
          ensure
            clients.close
          end
        end
      end
    end
  end

  it "ignores locations with ports that do not exist" do
    {"grpc://h:99999999999", "grpc+tls://h:4294967297", "grpc://h:0", "grpc://h:65536"}.each do |uri|
      Flight::Location.new(uri).endpoint?.should be_nil
    end
  end

  describe "FlightClient" do
    it "does not let a request that waits for flow-control window block others" do
      with_scripted_server(->(socket : TCPSocket) do
        # The first call gets no window, the second one, which needs none, is answered
        H2.write_frame(socket, H2::FRAME_SETTINGS, 0_u8, 0_u32, Bytes[0, 4, 0, 0, 0, 0])
        while frame = H2.read_frame(socket)
          next unless frame.type == H2::FRAME_HEADERS && frame.stream_id == 3_u32
          H2.write_frame(socket, H2::FRAME_HEADERS, H2::FLAG_END_HEADERS | H2::FLAG_END_STREAM, 3_u32,
            H2::Hpack.encode_headers([{":status", "200"}, {"grpc-status", "5"}, {"grpc-message", "second"}]))
        end
      end) do |port|
        client = Flight::FlightClient.connect("127.0.0.1", port, read_timeout: 3.seconds, reconnect: false)
        begin
          sleep 50.milliseconds
          spawn { client.do_action(Flight::Action.new("a")) rescue nil }
          sleep 50.milliseconds
          expect_raises(Flight::RpcError, /second/) { client.do_action(Flight::Action.new("b")) }
        ensure
          client.close
        end
      end
    end

    it "gives up on a server that never completes the TLS handshake, or never speaks HTTP/2" do
      dribble = ->(socket : TCPSocket) do
        # A TLS record that arrives byte by byte
        socket.sync = true
        socket.write(Bytes[22, 3, 3, 64, 0])
        loop { socket.write_byte(2_u8); sleep 20.milliseconds }
      end
      with_scripted_server(dribble, preface: false) do |port|
        started = Time.instant
        expect_raises(IO::TimeoutError) do
          Flight::FlightClient.connect("127.0.0.1", port, tls_context: Support.client_tls, connect_timeout: 200.milliseconds)
        end
        (Time.instant - started).should be < 2.seconds
      end
      with_scripted_server(->(socket : TCPSocket) { sleep 5.seconds; nil }, preface: false) do |port|
        client = Flight::FlightClient.connect("127.0.0.1", port, connect_timeout: 200.milliseconds, reconnect: false)
        result = Channel(Exception?).new(1)
        spawn do
          echo(client)
          result.send(nil)
        rescue ex
          result.send(ex)
        end
        select
        when error = result.receive then error.should be_a(IO::Error)
        when timeout(3.seconds) then fail "Still waiting"
        end
        client.close
      end
    end

    it "still serves a request that crosses the announcement that an idle connection closes" do
      with_checked_pool do |pool|
        Support.with_flight(pool, echo_service, idle_timeout: 50.milliseconds) do |_client, server|
          RawPeer.open(server.port) do |peer|
            peer.await_goaway.should eq(H2::ERR_NO_ERROR)
            peer.call(1_u32, Flight::PATH_DO_ACTION, Flight::Action.new("echo", "late".to_slice).to_proto)
            peer.await_status(1_u32).should eq("0")
            peer.frame(H2::FRAME_PING, H2::FLAG_ACK, 0_u32, "shutdown".to_slice)
            peer.await_goaway.should eq(H2::ERR_NO_ERROR)
            peer.call(3_u32, Flight::PATH_DO_ACTION, Flight::Action.new("echo", "too late".to_slice).to_proto)
            peer.await_reset(3_u32).should eq(H2::ERR_REFUSED_STREAM)
          end
        end
      end
    end

    it "serves the last stream id there is, and none after it" do
      with_checked_pool do |pool|
        Support.with_flight(pool, echo_service) do |_client, server|
          RawPeer.open(server.port) do |peer|
            peer.call(0x7FFF_FFFF_u32, Flight::PATH_DO_ACTION, Flight::Action.new("echo", "last".to_slice).to_proto)
            peer.await_status(0x7FFF_FFFF_u32).should eq("0")
            peer.sync.should be_true
            peer.call(1_u32, Flight::PATH_DO_ACTION, Flight::Action.new("echo", "reused".to_slice).to_proto)
            peer.await_goaway.should_not eq(H2::ERR_NO_ERROR)
          end
        end
      end
    end

    it "keeps an idle connection beyond the time to connect" do
      with_checked_pool do |pool|
        Support.with_flight(pool, echo_service, client: {connect_timeout: 100.milliseconds, reconnect: false}) do |client, _server|
          sleep 250.milliseconds
          echo(client).should eq("x")
        end
      end
    end

    it "reports the status of an HTTP response that is not gRPC, without waiting for its body" do
      with_scripted_server(->(socket : TCPSocket) do
        id = await_request(socket)
        H2.write_frame(socket, H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, id, H2::Hpack.encode_headers([{":status", "503"}, {"content-type", "text/html"}]))
        H2.write_frame(socket, H2::FRAME_DATA, 0_u8, id, "<html>try later</html>".to_slice)
        sleep 1.second
      end) do |port|
        client = Flight::FlightClient.connect("127.0.0.1", port, reconnect: false)
        begin
          error = expect_raises(Flight::RpcError, /HTTP status 503/) { echo(client) }
          error.code.should eq(14)
        ensure
          client.close
        end
      end
    end

    it "stops a server whose response cannot be decompressed" do
      reset = Channel(Bool).new(1)
      with_scripted_server(->(socket : TCPSocket) do
        id = await_request(socket)
        H2.write_frame(socket, H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, id, H2::Hpack.encode_headers([{":status", "200"}, {"grpc-encoding", "gzip"}]))
        H2.write_frame(socket, H2::FRAME_DATA, 0_u8, id, Bytes[1, 0, 0, 0, 3, 1, 2, 3])
        while frame = H2.read_frame(socket)
          reset.send(true) if frame.type == H2::FRAME_RST_STREAM && frame.stream_id == id
        end
      end) do |port|
        client = Flight::FlightClient.connect("127.0.0.1", port, reconnect: false)
        begin
          expect_raises(Arrow::Error, /gzip/) { echo(client) }
          select
          when reset.receive
          when timeout(3.seconds) then fail "The call was not reset"
          end
        ensure
          client.close
        end
      end
    end

    it "closes every connection it has opened" do
      with_checked_pool do |pool|
        gate = Channel(Nil).new
        service = echo_service
        service.get = ->(_ticket : Flight::Ticket) { Support::EndlessStream.new { Support.int_batch(10, pool) }.as(Arrow::BatchStream) }
        Support.with_flight(pool, service) do |client, server|
          streams = Array.new(4) do
            # The next call finds the stream IDs used up, and opens another connection
            client.spec_latest.spec_exhaust
            client.do_get(Flight::Ticket.new("x"))
          end
          server.connection_count.should be > 2
          client.close
          Support.wait_until { server.connection_count == 0 }.should be_true
          streams.each(&.close)
        end
        gate.close
      end
    end

    it "is told that messages of 2 GiB are not possible" do
      writer = H2::ConnectionWriter.new(IO::Memory.new)
      writer.register_stream(1_u32)
      # Never read, as the size is checked first
      huge = Bytes.new(Pointer(UInt8).new(4096_u64), Int32::MAX - 3)
      header = Bytes.new(100)
      expect_raises(H2::MessageTooLargeError) { writer.write_grpc_message(1_u32, huge) }
      {nil, "zstd"}.each do |compression|
        expect_raises(H2::MessageTooLargeError) { writer.write_flight_data_message(1_u32, header, huge, compression: compression) }
        expect_raises(H2::MessageTooLargeError) { writer.write_headers_and_flight_data_message(1_u32, header, header, huge, compression: compression) }
        expect_raises(H2::MessageTooLargeError) { writer.write_multi_flight_data_response(1_u32, header, [{header, huge}], header, compression: compression) }
      end
    end
  end

  describe "certificates" do
    it "can be replaced while the server is running" do
      with_checked_pool do |pool|
        Support.with_flight(pool, echo_service, client: {tls_context: Support.client_tls}, tls_context: Support.server_tls) do |client, server|
          echo(client).should eq("x")
          serial = client.spec_server_certificate
          replaced = 0
          clients = Array.new(8) do |i|
            if i == 4
              server.tls_context = Support.server_tls(name: "renewed")
            end
            other = Flight::FlightClient.connect("127.0.0.1", server.port, tls_context: Support.client_tls)
            echo(other, "#{i}").should eq("#{i}")
            replaced += 1 if other.spec_server_certificate != serial
            other
          end
          replaced.should eq(4)
          echo(client).should eq("x")
          clients.each(&.close)
        end
        plain = Flight::FlightServer.new(echo_service, pool: pool)
        expect_raises(ArgumentError, /without TLS/) { plain.tls_context = Support.server_tls }
        plain.stop
      end
    end
  end

  describe "credentials" do
    it "cannot smuggle header fields into a request or a response" do
      with_checked_pool do |pool|
        service = echo_service
        service.action = ->(action : Flight::Action) do
          Flight::RequestContext.current.not_nil!.response_headers["x-note"] = String.new(action.body)
          [Flight::ActionResult.new(action.body)]
        end
        Support.with_flight(pool, service) do |client, _server|
          action = Flight::Action.new("echo", "fine".to_slice)
          {"a\r\nx-admin: 1", "a\nb", "a\0b", "a\u007fb"}.each do |value|
            error = expect_raises(ArgumentError) { client.do_action(action, headers: {"x-user" => value}) }
            error.message.not_nil!.should_not contain(value)
            expect_raises(ArgumentError) { client.set_header("x-user", value) }
            expect_raises(ArgumentError) { client.use_authorization(value) }
            expect_raises(ArgumentError) { Flight::FlightClient.connect("127.0.0.1", 1, auth_token: value, headers: {} of String => String) }
            # The client learns that the handler failed
            expect_raises(Flight::RpcError, /Invalid response header/) { client.do_action(Flight::Action.new("echo", value.to_slice)) }
          end
          {"", "a b", ":path", "x\r\ny", "ü"}.each do |name|
            expect_raises(ArgumentError) { client.do_action(action, headers: {name => "1"}) }
          end
          client.do_action(action, headers: {"X-User" => "tab\tand ümlaut"}).size.should eq(1)
        end
      end
    end

    it "do not appear when objects are inspected" do
      with_checked_pool do |pool|
        seen = ""
        service = echo_service
        service.action = ->(action : Flight::Action) do
          seen = Flight::RequestContext.current.inspect
          [Flight::ActionResult.new(action.body)]
        end
        authenticator = Flight::BasicAuthenticator.new { |user, password| Flight::AuthContext.new(user) if password == "hunter2" }
        Support.with_flight(pool, service, authenticator: authenticator, client: {headers: {"x-key" => "hunter2"}}) do |client, _server|
          token = String.new(client.authenticate("ada", "hunter2"))
          echo(client)
          clients = Flight::FlightClientPool.new(auth_token: "hunter2")
          [
            client.inspect, client.to_s, client.pretty_inspect, clients.inspect, clients.pretty_inspect, seen, authenticator.inspect,
            authenticator.pretty_inspect, Flight::BasicAuth.new("ada", "hunter2").inspect,
            Flight::HandshakeRequest.new(0_u64, "hunter2".to_slice).inspect, Flight::HandshakeResponse.new(0_u64, "hunter2".to_slice).inspect,
          ].each do |text|
            text.should_not contain("hunter2")
            text.should_not contain("[104,") # as bytes
            text.should_not contain(token)
          end
          clients.close
        end
      end
    end

    it "leaves no trace of tokens in the authenticator" do
      authenticator = Flight::BasicAuthenticator.new { |user, _password| Flight::AuthContext.new(user) }
      token = authenticator.login("ada", "x").not_nil!
      authenticator.authenticate({"authorization" => "Bearer #{token}"}).try(&.principal).should eq("ada")
      authenticator.spec_session_keys.each(&.should_not eq(token.to_slice))
      authenticator.authenticate({"authorization" => "Bearer #{token[..-2]}"}).should be_nil
      authenticator.logout(token)
      authenticator.authenticate({"authorization" => "Bearer #{token}"}).should be_nil
    end
  end
end

class Arrow::Flight::BasicAuthenticator
  def spec_session_keys
    @sessions.keys
  end
end

class Arrow::Flight::FlightClient
  def spec_latest : FlightClient
    @successor || self
  end

  def spec_exhaust : Nil
    @next_stream_id = 0x7FFF_FFFF_u32
  end

  def spec_server_certificate : String
    @io.as(TlsTransport).peer_certificate.not_nil!.digest("SHA256").hexstring
  end
end
