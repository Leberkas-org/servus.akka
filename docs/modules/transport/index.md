# Transport

Talking to a device over TCP means more than sending bytes. You
have to open the connection, notice when it drops, and open it again. The transport does that for you and gives
you a single Akka.Streams `Flow`: commands go in, events come out.

<likec4-view view-id="transportOverview" style="height: 700px"></likec4-view>

- **Your code** sends commands such as "connect" or "send these bytes" and gets events such as "connected",
  "data arrived" or "disconnected" back.
- **`TcpTransport`** owns the socket. It opens and closes the connection and reports everything that happens to
  it as an event.
- **`ReconnectingTransport`** is optional. Put it in front of `TcpTransport` and a lost connection is opened again
  automatically.

## Example

```csharp
var transport = ReconnectingTransport.Wrap(new TcpTransport(system));

var commands = Source.Queue<ITransportOutbound>(16, OverflowStrategy.Backpressure)
    .Via(transport.Create())
    .To(Sink.ForEach<ITransportInbound>(evt => Console.WriteLine(evt)))
    .Run(system.Materializer());

await commands.OfferAsync(new ConnectTransport(new TcpTransportOptions { Host = "192.168.1.20", Port = 60128 }));
await commands.OfferAsync(new TransportData(ByteString.FromString("PWRQSTN\r")));
```

This connects, sends one command and prints every event, including reconnects when the device restarts.

## Read next

- [**Messages**](./messages): every command and event, and the order they come in.
- [**TCP Transport**](./tcp): options, timeouts and what each failure reports.
- [**Reconnect**](./reconnect): when it reconnects, backoff, and data sent while disconnected.
- [**Testing**](./testing): testing your code without a real device.
