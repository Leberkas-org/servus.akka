# Proposal

## Why

Patchbay's protocol clients (Eiscp, Modbus, Midea) each wire their own `TcpStream` connection and none of them can tell a protocol "you are connected now" or "you were dropped", so reconnecting, handshakes and state re-sync are reinvented or missing per library. A transport built for GaudiHTTP exists only on the unmerged `archive/transport` branch; it is performance-first (QUIC, pooling, zero-copy) and too large to maintain for this purpose, but its message contract is the right shape. Servus.Akka is the place for a small, general Akka.NET TCP transport that Patchbay and other projects can share.

## What Changes

- New `Servus.Akka.Transport` namespace in the existing Servus.Akka package.
- A transport is an Akka.Streams flow from outbound messages (connect, disconnect, data) to inbound messages (connected, disconnected with a reason, error with a fatal flag, data), so the layer above sees the connection lifecycle in-band.
- A TCP implementation on Akka's `TcpStream` with connect timeout and optional idle timeout. Data is carried as `ByteString`; no buffer pooling.
- A reusable reconnect stage: exponential backoff with jitter and a cap, optional attempt limit, a bounded buffer for data sent while disconnected that is replayed or dropped by policy.
- A public check that tells normal teardown (cancellation, socket, IO, disposed) from real failures.
- Code on top of a transport depends only on the contract, so its tests can swap in an in-memory fake. The package ships no test code; the transport's own fake lives in the test project.
- New package dependency on Akka.Streams.
- Message and enum names follow the `archive/transport` contract so the two can converge later; types are new, not copied, and GaudiHTTP is unaffected.
- Out of scope: TLS, QUIC, stream multiplexing, connection pooling, listeners (server side), merging `archive/transport`.

## Capabilities

### New Capabilities
- `tcp-transport`: the transport message contract, the TCP implementation, teardown classification, and keeping the transport replaceable in tests.
- `transport-reconnect`: automatic reconnection with backoff and handling of data sent while disconnected.

### Modified Capabilities

## Impact

- New code under `src/Servus.Akka/Transport/`, tests under `src/Servus.Akka.Tests/Transport/`, docs under `docs/modules/transport/`.
- `Servus.Akka.csproj` gains an Akka.Streams reference.
- Released as a minor version (0.4.0); Patchbay's base library depends on that release.
- No change to existing public APIs; GaudiHTTP keeps its submodule pin.
