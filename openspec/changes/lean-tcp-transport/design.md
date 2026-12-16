# Design

## Context

Servus.Akka targets net8.0, references Akka.Hosting, Microsoft.Extensions.DependencyInjection and Servus, tests with xunit v3 and Akka.Hosting.TestKit, documents modules in VitePress under `docs/modules/`, and releases one package through release-please.

The `archive/transport` branch (131 commits on top of `df3cad5`, mostly by st0o0) holds a full transport for GaudiHTTP: TCP, TLS and QUIC clients and listeners, pooled `WireBuffer` data, object pools and connection pooling. GaudiHTTP's submodule pins its last commit `9e79e60`. Its reconnect logic (`ReconnectPolicy`, `ReconnectBackoff`) lives in GaudiHTTP, not in that branch. Both are MIT licensed.

Patchbay's three protocol libraries each run a `BidiFlow` codec joined to `TcpStream().OutgoingConnection` inside a stream-owner actor; none reconnect except Midea, which reconnects on the next command and keeps its own idle timeout and handshake.

## Goals / Non-Goals

**Goals:**
- A transport small enough to read in one sitting, built on Akka.Streams' own TCP support.
- Same message names as `archive/transport` where the concepts overlap, so the two could converge later.
- Everything Patchbay needs to stop owning sockets: lifecycle messages, reconnect, teardown classification, and a contract small enough to fake in tests.

**Non-Goals:**
- Throughput tuning, buffer pooling, zero-copy.
- TLS, QUIC, multiplexed streams, listeners, connection pooling, proxies.
- Changing or merging `archive/transport`, or touching GaudiHTTP.

## Decisions

**Contract.** `ITransportFactory.Create()` returns `Flow<ITransportOutbound, ITransportInbound, NotUsed>`. Outbound: `ConnectTransport(TransportOptions)`, `DisconnectTransport(DisconnectReason)`, `TransportData(ByteString)`. Inbound: `TransportConnected(ConnectionInfo)`, `TransportDisconnected(DisconnectReason)`, `TransportError(Exception, bool Fatal)`, `TransportReconnecting(int Attempt, TimeSpan Delay)`, `TransportData`. `DisconnectReason` keeps all five values. The stream-multiplexing messages of `archive/transport` are left out.
*Alternative:* reuse the `archive/transport` files as is. Rejected because `TransportData` there wraps a pooled `WireBuffer` that consumers must return, which is exactly the burden this transport removes.

**`ByteString` for data.** Akka's immutable `ByteString` is what `TcpStream` produces and what the Patchbay codecs already consume, so no copying or ownership rules appear at the boundary.

**TCP on Akka `TcpStream`.** A custom `GraphStage` owns the lifecycle. On `ConnectTransport` it materializes `Source.Queue → TcpStream().OutgoingConnection(host, port, connectTimeout, idleTimeout) → Sink` through its sub-materializer and wires the queue and sink back with async callbacks; on disconnect or completion it tears that inner stream down and emits `TransportDisconnected`. Connect and idle timeouts map to `DisconnectReason.Timeout`, peer close and reset to `Transient`, an outbound `DisconnectTransport` to its own reason (default `Graceful`). DNS failures and invalid options are fatal.
*Alternative:* raw `Socket` with `SocketAsyncEventArgs` as in `archive/transport`. Rejected: faster but much more code to own, and `TcpStream` already handles back-pressure.

**`TransportOptions`.** A record with `Host`, `Port`, `ConnectTimeout` (default 10 s) and optional `IdleTimeout`. One `TcpTransportOptions` subtype keeps room for other transports without adding them now.

**Reconnect as a separate wrapper.** `ReconnectingTransport.Wrap(ITransportFactory inner, ReconnectOptions options)` returns another `ITransportFactory`, implemented as a `GraphStage` placed in front of the inner flow. It remembers the last `ConnectTransport`, schedules retries with a named stage timer, emits `TransportReconnecting` before each attempt and buffers `TransportData` while disconnected. `ReconnectOptions`: `InitialDelay` (100 ms), `MaxDelay` (30 s), `Multiplier` (2.0), `Jitter` (on), `MaxAttempts` (null = unlimited), `BufferSize` (64), `BufferPolicy` (`Replay` or `Drop`, default `Replay`).
*Alternative:* bake reconnect into the TCP stage. Rejected so a fake in tests and any later transport get the same behaviour.

**Backoff from Servus.** The delay comes from `Servus.Resilience.Backoff` (Servus ≥ 0.35.0), which already implements exponential growth with a cap and ±25 % jitter. `ReconnectOptions.DelayBefore(attempt)` adds only the immediate first attempt. *Alternative:* an own `ReconnectBackoff` with adjustable jitter and a seedable `Random`. Rejected to keep one backoff implementation across the Servus packages; tests switch jitter off instead of seeding it.

**Teardown check.** `TransportErrors.IsTeardown(Exception)` is public, so consumers apply the same rule. The TCP stage swallows teardown exceptions only after it was asked to disconnect; otherwise they become non-fatal errors.

**Fake transport in the test project.** No test code ships in the package. `FakeTransport` lives in `Servus.Akka.Tests` and exposes a controller with `AcceptNextConnect()`, `RefuseNextConnect(Exception)`, `Push(ByteString)`, `Drop(DisconnectReason)` and a channel of outbound data. It implements `ITransportFactory`, so the reconnect wrapper is tested without sockets. *Alternative:* ship it in the package (or a separate TestKit package) for downstream tests. Rejected: test code does not belong in a production library, and downstream projects such as Patchbay keep their own fake of this small contract in their test projects.

**Packaging.** Same package and namespace root; add an explicit Akka.Streams reference with the same open-ended range style as the existing ones. Released as 0.4.0 by setting `"release-as": "0.4.0"` in `release-please-config.json` for that one release (the pre-major config would otherwise turn `feat` into a patch, and commits carry no footers), removed again afterwards.

## Risks / Trade-offs

- [Sub-materializing the TCP flow inside a stage is easy to get wrong on shutdown] → tests cover disconnect during connect, during a pending read and on downstream cancel; the stage completes the inner queue and cancels the inner sink in `PostStop`.
- [Same names as `archive/transport` but different types could confuse a future merge] → the docs page states that the two are separate and lists the differences.
- [Replaying buffered data is wrong for commands that must not run twice] → replay is a policy, and the Patchbay layer decides per protocol.
- [`TcpStream` is slower than raw sockets] → accepted; throughput is a non-goal.

## Migration Plan

Additive only. Merge to `main`, release 0.4.0, then Patchbay references it. Rollback is removing the namespace in a later release; nothing else depends on it yet. `archive/transport` stays as it is.
