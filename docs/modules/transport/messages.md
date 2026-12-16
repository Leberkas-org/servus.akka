# Messages

Everything that passes through a transport is a message: commands you send in, events you get back.

## Commands

| Command | What it does |
|---|---|
| `ConnectTransport(options)` | Opens the connection. Nothing happens before you send this. |
| `TransportData(bytes)` | Writes bytes to the connection. |
| `DisconnectTransport()` | Closes the connection. The flow keeps running, so you can connect again later. |

## Events

| Event | When |
|---|---|
| `TransportConnected` | The connection is open. Carries the local and remote endpoint. Always comes before any data. |
| `TransportData` | Bytes arrived, in the order they were received. |
| `TransportDisconnected(reason)` | The connection is closed, or opening it failed. See [reasons](#why-a-connection-ended). |
| `TransportError(exception, fatal)` | Something went wrong. `fatal` means trying again with the same options will not help, e.g. the host name does not exist. |
| `TransportReconnecting(attempt, delay)` | Only with [reconnect](./reconnect): the next attempt starts after `delay`. |

`TransportData` wraps an immutable `ByteString`, so there is nothing to release.

## Order

A connection from start to end:

<likec4-view view-id="connectAndSend" style="height: 550px"></likec4-view>

You can rely on these rules:

- Every `ConnectTransport` ends with exactly one `TransportDisconnected`, whether the connection ever opened or not.
- If an error ends the connection, its `TransportError` comes right before the `TransportDisconnected`.
- Data you send while not connected is not written. You get a non-fatal `TransportError` instead.
  `ReconnectingTransport` can [hold that data and send it after reconnecting](./reconnect#data-sent-while-disconnected).

## Why a connection ended

| `DisconnectReason` | Meaning |
|---|---|
| `Graceful` | You sent `DisconnectTransport`. |
| `Transient` | The peer closed or reset an open connection. |
| `Timeout` | Connecting took longer than `ConnectTimeout`, or nothing was sent or received for `IdleTimeout`. |
| `Error` | The connection could not be opened (refused, unknown host, invalid options). |
| `Evicted` | Closed to make room for another connection. Not used by the TCP transport. |

[`ReconnectingTransport`](./reconnect) reconnects after every reason except `Graceful`.

## Closing sockets yourself

`TransportErrors.IsTeardown(exception)` returns `true` for the exceptions you normally see while a connection is
being closed (cancellation, socket, IO, object disposed). The TCP transport already filters these out. Use the
check if your own code closes sockets or cancels streams.

## Types

All types are in the `Servus.Akka.Transport` namespace: `ITransportFactory`, `ITransportOutbound`,
`ITransportInbound`, `ConnectTransport`, `DisconnectTransport`, `TransportData`, `TransportConnected`,
`TransportDisconnected`, `TransportError`, `TransportReconnecting`, `DisconnectReason`, `ConnectionInfo`,
`TransportOptions`, `TcpTransportOptions`, `TcpTransport`, `TransportErrors`, `ReconnectingTransport`,
`ReconnectOptions`, `ReconnectBufferPolicy`, `ReconnectFailedException`, `TransportDataDiscardedException`.
