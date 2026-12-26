# arrow-flight

Pure-Crystal Apache Arrow Flight RPC server (`Arrow::Flight::FlightServer`), multiplexed HTTP/2 gRPC client (`Arrow::Flight::FlightClient`), connection pool (`Arrow::Flight::FlightClientPool`), RFC 7540 HTTP/2 + RFC 7541 HPACK + gRPC framing (`Arrow::Flight::H2Grpc`), and `Flight.proto` Protobuf v3 wire codec (`Arrow::Flight::Protobuf`).

Part of the [arrow-cr](https://github.com/arrow-cr) workspace.

## Features

- **Concurrent Arrow Flight Server (`Arrow::Flight::FlightServer`)**: Multi-fiber HTTP/2 (h2c and h2 over TLS/mTLS with ALPN) gRPC server supporting every RPC of Arrow Flight: `Handshake`, `ListFlights`, `GetFlightInfo`, `PollFlightInfo`, `GetSchema`, `DoGet`, `DoPut`, `DoExchange`, `DoAction`, and `ListActions`. Failures carry gRPC status codes, raised by the client as `Arrow::Flight::RpcError` (`#code`, `#details`).
- **Streaming in both directions**: `DoPut` and `DoExchange` hand batches over as they arrive, with backpressure, and can answer before the upload ends. Application metadata travels with batches or alone (`FlightChunk`).
- **Extensible Service Contract (`Arrow::Flight::FlightService`)**: Implement one clean Crystal module to expose custom datasets or query engines, with optional `AuthContext` / `RequestContext` authentication interceptors, user names and passwords (`BasicAuthenticator`), and cooperative `CancellationToken` propagation on HTTP/2 `RST_STREAM`.
- **Multiplexed Streaming Client (`Arrow::Flight::FlightClient`)**: Single-connection HTTP/2 stream multiplexing for fibers of any execution context, incremental `Arrow::BatchStream` decoding, TLS/mTLS (`TlsContext`), Bearer and basic authentication, per-stream timeouts, cancellation (`CallScope`), reconnecting, and gzip/zstd gRPC message compression.
- **Endpoint locations (`Arrow::Flight::EndpointClient`)**: Fetches endpoints from the locations they name, with fallbacks, `arrow-flight-reuse-connection://?`, and renewal of expired endpoints.
- **Connection Pool (`Arrow::Flight::FlightClientPool`)**: Thread-safe per-endpoint HTTP/2 multiplexed pool with single-flight dialing, retries of RPCs which no server has executed, dial-failure backoff, and idle eviction.
- **Low-GC Wire Layer (`Arrow::Flight::H2Grpc` & `WireCodec`)**: Off-GC pooled `NativeByteBuffer` framing, zero-copy `FlightData` Protobuf scanning, RFC 7540 connection and per-stream flow control, and RFC 7541 HPACK + Huffman coding.

## Installation

### Native Prerequisites

`arrow-flight` depends on `compress-cr/zstd`, which links against `libzstd` via `pkg-config`:

- **macOS (Homebrew)**: `brew install zstd pkg-config`
- **Debian / Ubuntu**: `sudo apt-get install libzstd-dev pkg-config`

### Shard Dependency

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-flight:
    github: arrow-cr/arrow-flight
    version: ~> 1.0.0
```

Then run `shards install`.

## Quick Example

```crystal
require "arrow-flight"

class EchoFlightService
  include Arrow::Flight::FlightService

  def initialize(@schema : Arrow::Schema, @batch : Arrow::RecordBatch)
  end

  def get_flight_info(descriptor : Arrow::Flight::FlightDescriptor) : Arrow::Flight::FlightInfo
    endpoint = Arrow::Flight::FlightEndpoint.new(Arrow::Flight::Ticket.new("demo"))
    Arrow::Flight::FlightInfo.new(
      Arrow::Flight::WireCodec.encode_schema(@schema),
      descriptor,
      [endpoint],
      total_records: @batch.row_count.to_i64,
    )
  end

  def list_flights(criteria : Arrow::Flight::Criteria) : Array(Arrow::Flight::FlightInfo)
    [get_flight_info(Arrow::Flight::FlightDescriptor.for_path(["demo"]))]
  end

  def do_get(ticket : Arrow::Flight::Ticket) : Arrow::BatchStream
    Arrow::SingleBatchStream.new(@schema, @batch.retain)
  end

  def do_put(
    descriptor : Arrow::Flight::FlightDescriptor,
    schema : Arrow::Schema,
    batches : Array(Arrow::RecordBatch),
  ) : Arrow::Flight::PutResult
    batches.each(&.release)
    Arrow::Flight::PutResult.new
  end

  def do_action(action : Arrow::Flight::Action) : Array(Arrow::Flight::ActionResult)
    [Arrow::Flight::ActionResult.new("ok".to_slice)]
  end
end

schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64])] of Arrow::ColumnArray)

server = Arrow::Flight::FlightServer.new(EchoFlightService.new(schema, batch), host: "127.0.0.1", port: 0)
server.start

begin
  client = Arrow::Flight::FlightClient.connect("127.0.0.1", server.port)
  begin
    info = client.get_flight_info(Arrow::Flight::FlightDescriptor.for_command("SELECT * FROM demo"))
    stream = client.do_get(info.endpoints[0].ticket)
    begin
      stream.each_batch do |received|
        begin
          puts "Received #{received.row_count} rows"
        ensure
          received.release
        end
      end
    ensure
      stream.close
    end
  ensure
    client.close
  end
ensure
  server.stop
  batch.release
end
```

## Streaming uploads and exchanges

`#do_put` gets the batches of an upload in an array, up to `max_put_bytes` of them. Override `#do_put_stream` instead to process them as they arrive, in bounded memory:

```crystal
def do_put_stream(reader : Arrow::Flight::FlightDataReader, results : Arrow::Flight::PutResultWriter) : Nil
  while batch = reader.next_batch
    begin
      store(reader.descriptor, batch)
    ensure
      batch.release
    end
    # Reaches the client before it has sent everything
    results.write(Arrow::Flight::PutResult.new("stored".to_slice))
  end
end

def do_exchange(reader : Arrow::Flight::FlightDataReader, writer : Arrow::Flight::FlightDataWriter) : Nil
  while chunk = reader.next_chunk
    begin
      if batch = chunk.batch
        writer.write(batch, chunk.app_metadata)
      elsif metadata = chunk.app_metadata
        writer.write_metadata(metadata)
      end
    ensure
      chunk.release
    end
  end
end
```

On the client:

```crystal
exchange = client.do_exchange(Arrow::Flight::FlightDescriptor.for_command("echo"))
begin
  exchange.write(batch, "first".to_slice)
  if answer = exchange.reader.next_chunk
    answer.release
  end
  exchange.finish
ensure
  exchange.close
end
```

A handler that keeps the whole upload, as `#do_put` does, is about a quarter slower than one that streams once the upload
exceeds what the memory pool caches (64 MiB of buffers up to 8 MiB), because the system has to map the memory again for every
upload. `Arrow::MemoryPool.new(max_cache_bytes: ...)` raises that limit.

## Types, dictionaries and compression

Every Arrow type can be sent and received, by all calls that carry batches. Strings, binaries and lists are sent with 32-bit
offsets; the 64-bit and view layouts are read as well.

`ipc_options` of `FlightServer.new`, `FlightClient.connect` and `FlightClientPool.new` selects how batches are sent. Receiving
needs no option.

```crystal
options = Arrow::IPC::WriteOptions.new(
  compression: :zstd,        # or :lz4_frame; compresses the buffers of each batch
  dictionary_update: :delta, # send only the values added to a dictionary, instead of all of them
)
server = Arrow::Flight::FlightServer.new(service, ipc_options: options)
```

- Dictionary-encoded columns stay encoded. A dictionary is sent before the first batch that uses it, and again only when its
  values change. `dictionaries: false` sends plain columns, for receivers without support for them.
- A `do_get` handler can override the options for its call with `RequestContext.current.ipc_options=`; for `do_exchange` and
  `do_put` pass them to `#begin`.
- `WireCodec.encode_schema` follows the options of the call, so a `FlightInfo` describes what the stream will carry.
- The `compression` argument (`"gzip"`, `"zstd"`) is a different thing: it compresses whole gRPC messages, which fewer
  implementations support.

## Authentication, TLS and cancellation

```crystal
authenticator = Arrow::Flight::BasicAuthenticator.new do |user, password|
  Arrow::Flight::AuthContext.new(user) if valid?(user, password)
end
server = Arrow::Flight::FlightServer.new(service, tls_context: server_context, authenticator: authenticator)

tls = Arrow::Flight::TlsContext.client(root_certificates: File.read("ca.pem"))
client = Arrow::Flight::FlightClient.connect("flight.example.com", 443, tls_context: tls)
client.authenticate_basic_token("ada", "secret") # later requests carry the token

# Cancels what the block started, including the streams it returned
scope = Arrow::Flight::CallScope.new
stream = scope.run(30.seconds) { client.do_get(ticket) }
scope.cancel("no longer needed")
```

## Limits and timeouts

All of these are arguments of `FlightServer.new`; the client and `FlightClientPool` take those that apply to them.

| Argument | Server | Client | Meaning |
| --- | --- | --- | --- |
| `max_message_bytes`, `max_decompressed_bytes` | 512 MiB, or the limit of the pool | 512 MiB | Largest message received, and largest batch once decompressed; larger ones fail with `RESOURCE_EXHAUSTED` |
| `max_connection_bytes` | 1 GiB | none | Unread data of all streams of a connection, and separately the dictionaries they keep between batches (1 GiB if not set) |
| `max_batch_bytes` | 256 MiB | 256 MiB | Larger batches are split when sent |
| `max_connections` | 2048 | | Further connections are refused |
| `max_put_bytes` | 1 GiB | | Largest upload that `#do_put` gets as an array; does not apply to `#do_put_stream` |
| `handshake_timeout`, `connect_timeout` | 20 s | 20 s | Until the connection is established |
| `request_timeout` | 60 s | | Until a unary request is complete |
| `idle_timeout` | 30 min | | Connections without RPCs are closed |
| `keepalive_interval`, `keepalive_timeout` | 5 min, 5 min | none, 60 s | HTTP/2 `PING`, and how long to wait for the answer |

Long-running queries are never cut off by these: a peer only has to answer pings, and the client reconnects once its idle connection was closed. TCP keepalive (60 s) is always enabled. Enable the client's `keepalive_interval` to notice a dead server sooner, but servers other than this one may refuse intervals below 5 minutes.

`server.stop` cancels running RPCs. `server.stop(drain_timeout: 30.seconds)` first lets them finish, while new ones are refused, and returns whether no handler is running any more.

A client used from several execution contexts takes a second file descriptor.

An idle connection is announced to be closed (`GOAWAY`) and still serves what crosses the announcement, so it may take up to two seconds more to close.

`FlightClientPool` repeats an RPC on another connection only if the server cannot have executed it: the connection was never established, or the server refused the stream. A refused upload is repeated only if its stream was not read yet. Everything else that fails because of a connection raises `UNAVAILABLE`; repeat it yourself if it is safe to execute twice.

## Exposing a server to untrusted networks

- Set `max_connections` and `max_put_bytes` to what the machine can hold: an established connection keeps up to 0.5 MB of buffers until `idle_timeout`, and every running `#do_put` its whole upload. A `limit_bytes` of the server's memory pool bounds all of them together.
- A connection may send 10,000 frames that carry nothing (`PING`, `SETTINGS`, `PRIORITY`, empty `DATA`, streams reset at once), and 1,000 more per second; beyond that it is closed with `ENHANCE_YOUR_CALM`. Header blocks end after 256 `CONTINUATION` frames, `SETTINGS` after 128 entries, and data beyond the advertised windows is a flow control error.
- The tokens that `BasicAuthenticator` issues are looked up by their SHA-256 digest, so the time of a comparison tells nothing about them. Compare secrets in authenticators of your own with `Crypto::Subtle.constant_time_compare`.
- Metadata with line breaks, zero bytes or invalid names raises `ArgumentError` on the client instead of being sent, and credentials do not appear in `#inspect`.
- `RequestContext#tenant_id` falls back to the `x-tenant-id` header, which any client can set. Use the `AuthContext` for decisions about access.
- `server.tls_context = renewed` replaces the certificate for connections accepted from then on; established ones continue.

### Latency on busy macOS machines

Before a scheduler of Crystal 1.22 blocks, it calls `sched_yield` a few times. On macOS each call lowers the
thread's priority for up to 10 ms, so small calls made one after another can have a 99th percentile of about
10 ms while other processes compete for the CPUs. This is not specific to Flight and does not depend on the
limits above. The library cannot avoid it: the scheduler that blocks is the one of the fiber that made the call.

## Testing

```bash
crystal spec
crystal spec --release -Darrow_gc_stress # finds buffers used after they were garbage-collected
```

## License

MIT
