# arrow-flight

Pure-Crystal Apache Arrow Flight RPC server (`Arrow::Flight::FlightServer`), multiplexed HTTP/2 gRPC client (`Arrow::Flight::FlightClient`), connection pool (`Arrow::Flight::FlightClientPool`), RFC 7540 HTTP/2 + RFC 7541 HPACK + gRPC framing (`Arrow::Flight::H2Grpc`), and `Flight.proto` Protobuf v3 wire codec (`Arrow::Flight::Protobuf`).

Part of the [arrow-cr](https://github.com/arrow-cr) workspace.

## Features

- **Concurrent Arrow Flight Server (`Arrow::Flight::FlightServer`)**: Multi-fiber HTTP/2 (h2c and h2 over TLS/mTLS with ALPN) gRPC server supporting `GetFlightInfo`, `GetSchema`, `ListFlights`, `DoGet`, `DoPut`, and `DoAction`.
- **Extensible Service Contract (`Arrow::Flight::FlightService`)**: Implement one clean Crystal module to expose custom datasets or query engines, with optional `AuthContext` / `RequestContext` authentication interceptors and cooperative `CancellationToken` propagation on HTTP/2 `RST_STREAM`.
- **Multiplexed Streaming Client (`Arrow::Flight::FlightClient`)**: Single-connection HTTP/2 stream multiplexing with bounded-channel incremental `Arrow::BatchStream` decoding (`#do_get`), streaming uploads (`#do_put`), TLS/ALPN, Bearer auth, per-stream timeouts, and gzip/zstd gRPC message compression.
- **Connection Pool (`Arrow::Flight::FlightClientPool`)**: Thread-safe per-endpoint HTTP/2 multiplexed pool with single-flight dialing, automatic retry on broken idle sockets, dial-failure backoff, and idle eviction.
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

## Testing

```bash
crystal spec
```

## License

MIT
