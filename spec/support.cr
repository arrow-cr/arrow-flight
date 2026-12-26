require "file_utils"
require "./spec_helper"

# `FlightService` whose handlers are blocks, for specs that need a particular behaviour.
class ScriptedFlightService
  include Arrow::Flight::FlightService

  alias F = Arrow::Flight

  property get : Proc(F::Ticket, Arrow::BatchStream)?
  property info : Proc(F::FlightDescriptor, F::FlightInfo)?
  property poll : Proc(F::FlightDescriptor, F::PollInfo)?
  property put : Proc(F::FlightDataReader, F::PutResultWriter, Nil)?
  property exchange : Proc(F::FlightDataReader, F::FlightDataWriter, Nil)?
  property action : Proc(F::Action, Array(F::ActionResult))?
  property shake : Proc(F::HandshakeStream, Nil)?

  def get_flight_info(descriptor : F::FlightDescriptor) : F::FlightInfo
    (@info || raise Arrow::UnsupportedError.new("no info")).call(descriptor)
  end

  def list_flights(criteria : F::Criteria) : Array(F::FlightInfo)
    [] of F::FlightInfo
  end

  def poll_flight_info(descriptor : F::FlightDescriptor) : F::PollInfo
    @poll.try(&.call(descriptor)) || super
  end

  def do_get(ticket : F::Ticket) : Arrow::BatchStream
    (@get || raise Arrow::UnsupportedError.new("no get")).call(ticket)
  end

  def do_put_stream(reader : F::FlightDataReader, results : F::PutResultWriter) : Nil
    if put = @put
      put.call(reader, results)
    else
      super
    end
  end

  def do_exchange(reader : F::FlightDataReader, writer : F::FlightDataWriter) : Nil
    if exchange = @exchange
      exchange.call(reader, writer)
    else
      super
    end
  end

  def do_action(action : F::Action) : Array(F::ActionResult)
    (@action || raise Arrow::UnsupportedError.new("no action")).call(action)
  end

  def handshake(stream : F::HandshakeStream) : Nil
    @shake.try(&.call(stream))
  end
end

module FlightSpecSupport
  SCHEMA = Arrow::Schema.new([Arrow::Field.new("v", Arrow::DataType.int64, nullable: false)])

  # Stream of the batches the block makes.
  class EndlessStream
    include Arrow::BatchStream

    def initialize(&@make : -> Arrow::RecordBatch)
    end

    def schema : Arrow::Schema
      SCHEMA
    end

    def next_batch : Arrow::RecordBatch?
      @make.call
    end

    def close : Nil
    end
  end

  extend self

  def int_batch(rows : Int32, pool : Arrow::MemoryPool, first : Int64 = 0_i64) : Arrow::RecordBatch
    Arrow::RecordBatch.new(SCHEMA, [
      Arrow::Int64Array.from_values(Array(Int64).new(rows) { |i| first + i }, pool: pool),
    ] of Arrow::ColumnArray)
  end

  def values(batch : Arrow::RecordBatch) : Array(Int64)
    batch["v"].as(Arrow::Int64Array).to_a.map(&.not_nil!)
  end

  def with_flight(pool : Arrow::MemoryPool, service : ScriptedFlightService, client : NamedTuple = NamedTuple.new, **options, &)
    ctx = Fiber::ExecutionContext::Parallel.new("flight-spec", maximum: 4)
    server = Arrow::Flight::FlightServer.new(service, **options, pool: pool, exec_ctx: ctx)
    server.start
    begin
      flight_client = Arrow::Flight::FlightClient.connect("127.0.0.1", server.port, **client)
      begin
        yield flight_client, server
      ensure
        flight_client.close
      end
    ensure
      server.stop
    end
  end

  def wait_until(limit : Time::Span = 10.seconds, &) : Bool
    deadline = Time.instant + limit
    until yield
      return false if Time.instant > deadline
      sleep 1.millisecond
    end
    true
  end

  # Certificate authority with a server certificate for 127.0.0.1/localhost and a client
  # certificate, created once per run.
  class_getter certificates : String do
    dir = File.tempname("arrow_flight_certs")
    Dir.mkdir_p(dir)
    at_exit { FileUtils.rm_rf(dir) }
    File.write("#{dir}/ext.cnf", "subjectAltName=IP:127.0.0.1,DNS:localhost\n")
    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", "#{dir}/ca.key", "-out", "#{dir}/ca.crt", "-days", "1", "-subj", "/CN=ArrowFlightSpecCA")
    {"server" => "/CN=127.0.0.1", "renewed" => "/CN=127.0.0.1", "client" => "/CN=spec-client"}.each do |name, subject|
      openssl("req", "-newkey", "rsa:2048", "-nodes", "-keyout", "#{dir}/#{name}.key", "-out", "#{dir}/#{name}.csr", "-subj", subject)
      openssl("x509", "-req", "-in", "#{dir}/#{name}.csr", "-CA", "#{dir}/ca.crt", "-CAkey", "#{dir}/ca.key", "-CAcreateserial",
        "-out", "#{dir}/#{name}.crt", "-days", "1", "-extfile", "#{dir}/ext.cnf")
    end
    dir
  end

  private def openssl(*args : String) : Nil
    error = IO::Memory.new
    raise "openssl failed: #{error}" unless Process.run("openssl", args.to_a, error: error).success?
  end

  def server_tls(mutual : Bool = false, name : String = "server") : OpenSSL::SSL::Context::Server
    context = OpenSSL::SSL::Context::Server.new
    context.certificate_chain = "#{certificates}/#{name}.crt"
    context.private_key = "#{certificates}/#{name}.key"
    if mutual
      context.ca_certificates = "#{certificates}/ca.crt"
      context.verify_mode = OpenSSL::SSL::VerifyMode::PEER | OpenSSL::SSL::VerifyMode::FAIL_IF_NO_PEER_CERT
    end
    context
  end

  def client_tls(certificate : Bool = false) : OpenSSL::SSL::Context::Client
    context = OpenSSL::SSL::Context::Client.new
    context.ca_certificates = "#{certificates}/ca.crt"
    if certificate
      context.certificate_chain = "#{certificates}/client.crt"
      context.private_key = "#{certificates}/client.key"
    end
    context
  end
end
