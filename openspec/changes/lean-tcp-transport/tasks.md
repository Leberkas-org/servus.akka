# Tasks

## 1. Setup

- [ ] 1.1 Push the `archive/transport` branch (on `9e79e60`) to origin and verify `git ls-remote origin archive/transport` lists it
- [ ] 1.2 Add an explicit Akka.Streams reference to `Servus.Akka.csproj` and verify `dotnet build src/Servus.Akka.slnx` succeeds

## 2. Contract and teardown

- [ ] 2.1 Add the outbound and inbound message types, `DisconnectReason`, `ConnectionInfo`, `TransportOptions`, `TcpTransportOptions` and `ITransportFactory` under `Transport/`, and verify the build succeeds with XML docs on every public type
- [ ] 2.2 Add `TransportErrors.IsTeardown` with tests for each teardown exception type and one non-teardown type, and verify the tests pass

## 3. Fake transport

- [ ] 3.1 Implement `FakeTransport` and its controller (accept, refuse, push, drop, outbound channel) and verify tests cover connect, refused connect, data in both directions and a scripted drop
- [ ] 3.2 Verify the fake emits no message before a connect message and exactly one disconnected message per connection

## 4. TCP transport

- [ ] 4.1 Implement the TCP stage on `TcpStream` with connect and idle timeout, and verify an echo-server test round-trips data in order
- [ ] 4.2 Map peer close, reset, connect timeout, idle timeout, refused and unresolvable host to the specified reasons and fatal flags, and verify one test per case passes
- [ ] 4.3 Verify a requested disconnect during a pending read emits only a graceful disconnect, a second connect after a disconnect works, and downstream cancel closes the socket
- [ ] 4.4 Write `docs/modules/transport/index.md` and `tcp.md` (contract, usage, differences to `archive/transport`) and verify the docs site builds with `npm run build` in `docs/`

## 5. Reconnect

- [ ] 5.1 Implement `ReconnectBackoff.Compute` and verify the growth, cap, jitter-bounds and 1 ms floor tests pass with a seeded `Random`
- [ ] 5.2 Implement `ReconnectingTransport` (retry after unplanned disconnect, no retry after requested disconnect or fatal error, reconnecting messages, attempt limit) and verify tests against the fake transport pass
- [ ] 5.3 Add the buffer with replay and drop policies and overflow reporting, and verify the replay-order, drop and overflow tests pass
- [ ] 5.4 Add an integration test that restarts a local echo server and verify data sent during the outage is replayed after reconnect
- [ ] 5.5 Write `docs/modules/transport/reconnect.md` with the options table and verify the docs site builds

## 6. Release

- [ ] 6.1 Verify the full test suite passes on Windows and Linux in CI
- [ ] 6.2 Set `"release-as": "0.4.0"` in `release-please-config.json`, verify release-please opens a 0.4.0 release PR and the package appears on NuGet after it is merged, then remove the setting
