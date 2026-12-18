# querious-flight

Pure-Crystal HTTP/2 (h2c and TLS+ALPN) gRPC Apache Arrow Flight server and client for Querious—the Crystal counterpart to Rust's `arrow-flight` and `tonic` gRPC stack in the Apache Arrow / DataFusion ecosystem.

## Features

- **Pure-Crystal HTTP/2 gRPC transport (`H2Grpc`):** Implements HTTP/2 framing, HPACK header compression, flow-control windows, multiplexed concurrent streams, optional TLS with ALPN (`h2`), and Zstd/Gzip gRPC message compression.
- **Official `FlightService` RPCs:** Supports `GetFlightInfo`, `ListFlights`, `DoGet`, `DoPut`, `DoAction`, `ListActions`, and `Handshake` with Arrow IPC schema/batch wire encoding (`WireCodec`).
- **Turnkey `QueriousFlightService` & `FlightServer`:** Serves any `Querious::Session` over Arrow Flight with custom action registration, Bearer/metadata authentication hooks (`AuthContext`), and `Fiber::ExecutionContext` concurrency.
- **High-throughput `FlightClient` & `FlightClientPool`:** Persistent pooled HTTP/2 gRPC connections for streaming `RecordBatchStream` consumption and parallel scatter-gather queries.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-flight:
    github: querious-cr/flight
    branch: main
```

**Native prerequisites:** `libzstd-dev`, `pkg-config` (gRPC Zstd compression), and `libssl-dev` (TLS/ALPN).

## Quick Example

```crystal
require "querious-flight"

session = Querious::Session.new
service = Querious::Flight::QueriousFlightService.new(session)
server = Querious::Flight::FlightServer.new(service, host: "127.0.0.1", port: 8815)
server.start

client = Querious::Flight::FlightClient.connect("127.0.0.1", server.port)
descriptor = Querious::Flight::FlightDescriptor.new(
  Querious::Flight::DescriptorType::Cmd,
  "SELECT 1 AS ok".to_slice,
)
info = client.get_flight_info(descriptor)
puts "Endpoints: #{info.endpoints.size}"

client.close
server.stop
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
