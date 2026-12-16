# Testing

Code built on a transport only sees an `ITransportFactory`, an interface with a single method. In tests, pass an
in-memory implementation instead of `TcpTransport` and play the device yourself: accept or refuse connects, push
bytes, drop the connection. No sockets, no real device.

The package ships no such fake, to keep test code out of production builds. Copy the one the transport's own
tests use as a starting point:
[`FakeTransport.cs`](https://github.com/Bavaria-Black/servus.akka/blob/main/src/Servus.Akka.Tests/Transport/FakeTransport.cs).

`ReconnectingTransport.Wrap` accepts any `ITransportFactory`, so you can test reconnect behaviour over the fake
too. Set `Jitter = false` in `ReconnectOptions` to get exact delays.

## Refused connects on Windows

When a test connects a real `TcpTransport` to a closed port, set `akka.io.tcp.finish-connect-retries = 0`.
Otherwise Akka IO retries the connect for about 12 s on Windows, and the test sees a `Timeout` instead of a refusal.
See [TCP Transport](./tcp#refused-connects-on-windows).
