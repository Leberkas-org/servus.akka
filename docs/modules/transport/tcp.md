# TCP Transport

`TcpTransport` is a TCP client built on Akka.Streams' `TcpStream`. It owns at most one connection at a time and
keeps running between connections.

<likec4-view view-id="tcpTransport" style="height: 800px"></likec4-view>

Each `ConnectTransport` resolves the host name, starts the connect timer and opens a connection substream on
`TcpStream`. The substream lives exactly as long as that one connection. The transport itself keeps running.

```csharp
var transport = new TcpTransport(system);

var (commands, done) = Source.Queue<ITransportOutbound>(16, OverflowStrategy.Backpressure)
    .Via(transport.Create())
    .ToMaterialized(Sink.ForEach<ITransportInbound>(message =>
    {
        switch (message)
        {
            case TransportConnected connected: /* handshake, re-sync state */ break;
            case TransportData data:           /* feed the codec */ break;
            case TransportDisconnected gone:   /* mark offline */ break;
            case TransportError error:         /* log; error.Fatal says whether retrying makes sense */ break;
        }
    }), Keep.Both)
    .Run(system.Materializer());

await commands.OfferAsync(new ConnectTransport(new TcpTransportOptions { Host = "192.168.1.20", Port = 60128 }));
await commands.OfferAsync(new TransportData(ByteString.FromString("PWRQSTN\r")));
```

In a protocol library the transport usually sits at the bottom of a `BidiFlow` codec:
`codec.Join(transport.Create())`. Wrap it with [`ReconnectingTransport`](./reconnect) to get reconnects.

## Options

`TcpTransportOptions` is a record. `Host` and `Port` are required.

| Option | Default | Meaning |
|---|---|---|
| `Host` | required | Host name or IP address. Names are resolved on every connect, IPv4 addresses first. |
| `Port` | required | 1 to 65535. |
| `ConnectTimeout` | 10 s | Name resolution plus connecting. When it expires the attempt ends with `Timeout`. |
| `IdleTimeout` | none | Closes the connection with `Timeout` when no bytes flowed in either direction for this long. |

## What you get back

| Situation | Messages |
|---|---|
| Connected | `TransportConnected` with local and remote endpoint |
| `DisconnectTransport(reason)` sent | only `TransportDisconnected(reason)`, even if a read was pending |
| Peer closed the connection | `TransportDisconnected(Transient)` |
| Peer reset the connection | `TransportError` (not fatal), `TransportDisconnected(Transient)` |
| Connection refused | `TransportError` (not fatal), `TransportDisconnected(Error)` |
| Connect timeout | `TransportDisconnected(Timeout)` |
| Idle timeout | `TransportDisconnected(Timeout)` |
| Host name does not exist | `TransportError` (fatal), `TransportDisconnected(Error)` |
| Invalid options (empty host, port out of range, non-positive timeout, other options type) | `TransportError` (fatal), `TransportDisconnected(Error)` |
| Data sent while not connected | `TransportError` (not fatal). The stream keeps running. |
| `ConnectTransport` while connected or connecting | `TransportError` (not fatal). The current connection stays open. |

Completing the input side closes the connection (`TransportDisconnected(Graceful)`) and then completes the flow.
Cancelling the output side closes the socket.

## Back-pressure

Writes go to the socket one at a time: while the socket has not taken the last write, the transport does not read
the next command. Reads from the socket happen only when downstream asks for the next message.

## Refused connects on Windows

Akka IO retries a failed connect `akka.io.tcp.finish-connect-retries` times (5 by default). A refused connect to
a closed port takes about 2 s on Windows, so it takes about 12 s until the transport reports it there. On Linux
it is immediate. Because the default `ConnectTimeout` is 10 s, a refusal on Windows with default settings shows up
as `TransportDisconnected(Timeout)` instead of an error. Lower that setting in your HOCON if refusals should be
reported faster and as such:

```text
akka.io.tcp.finish-connect-retries = 0
```
