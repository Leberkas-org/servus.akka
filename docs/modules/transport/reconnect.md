# Reconnect

`ReconnectingTransport.Wrap` wraps any `ITransportFactory` and reconnects it automatically when the connection
drops:

```csharp
var transport = ReconnectingTransport.Wrap(new TcpTransport(system), new ReconnectOptions
{
    MaxDelay = TimeSpan.FromSeconds(10),
    MaxAttempts = 20
});
```

The result is again an `ITransportFactory`. Use its flow exactly like the inner one.

<likec4-view view-id="reconnectingTransport"></likec4-view>

It sits between your code and the inner transport. It passes every message through and adds two things: a retry
timer that re-sends the last `ConnectTransport` after a lost connection, and a buffer that holds data you send
while the connection is down.

## When it reconnects

- After an **unplanned disconnect** it sends the last `ConnectTransport` again. That is any `TransportDisconnected`
  whose reason is not `Graceful`, including a failed first connect. No message from above is needed.
- **Not** after a `DisconnectTransport` sent from above. The next `ConnectTransport` starts over.
- **Not** after a fatal `TransportError` (unresolvable host, invalid options). The error is passed on unchanged.
- **Not** after a `Graceful` disconnect reported by the inner transport.

Every message from the inner transport is passed on, so you still see each `TransportDisconnected` and
`TransportError`. Before each attempt the wrapper emits `TransportReconnecting(attempt, delay)`. The attempt
counter starts at 1 after every lost connection and resets once connected.

What happens when the device restarts while connected: the first attempt is refused because the device is not
up yet, the second one succeeds and the data sent in between is replayed:

<likec4-view view-id="deviceRestart" style="height: 620px"></likec4-view>

When `MaxAttempts` attempts failed, the wrapper emits one fatal `TransportError` carrying a
`ReconnectFailedException` (with `Attempts` and `DiscardedMessages`) and stops trying:

<likec4-view view-id="giveUp" style="height: 600px"></likec4-view>

## Backoff

The first attempt starts immediately. Attempt `n ≥ 2` waits `InitialDelay × Multiplier^(n-2)`, capped at
`MaxDelay`, using `Backoff` from the Servus package (`Servus.Resilience`). With `Jitter` on (the default) each
delay is spread randomly by ±25 % and still never exceeds `MaxDelay`. With the defaults the delays are about
0, 100 ms, 200 ms, 400 ms, … up to 30 s.

`ReconnectOptions.DelayBefore(attempt)` returns the delay for an attempt, handy for logging. Turn `Jitter` off
in tests to get exact delays.

## Data sent while disconnected

While a connection is wanted but not open, during the first connect and between attempts, `TransportData`
from above is not passed to the inner transport:

- With `BufferPolicy = Replay` (default) it is held, up to `BufferSize` messages, and written in order right
  after the next `TransportConnected`, before anything sent later. When the buffer is full, further data is
  discarded and each discarded message is reported with a non-fatal `TransportError` carrying a
  `TransportDataDiscardedException`.
- With `BufferPolicy = Drop` it is discarded right away and reported the same way.

Held data is discarded, and reported, when you send `DisconnectTransport`, when the inner transport reports a
fatal error, and when reconnecting gives up (then the count is in `ReconnectFailedException.DiscardedMessages`).

Replaying is wrong for commands that must not run twice or that only make sense on the old connection. Choose
`Drop` for those protocols, or re-send what you need when you see `TransportConnected`.

## Options

| Option | Default | Meaning |
|---|---|---|
| `InitialDelay` | 100 ms | Delay before the second attempt. |
| `MaxDelay` | 30 s | Cap for the delay, jitter included. |
| `Multiplier` | 2.0 | Growth factor per attempt (≥ 1). |
| `Jitter` | `true` | Spread each delay randomly by ±25 %. |
| `MaxAttempts` | `null` | Attempts per lost connection before giving up. `null` never gives up. |
| `BufferSize` | 64 | Data messages held while disconnected. |
| `BufferPolicy` | `Replay` | `Replay` or `Drop`. |

`Wrap` throws `ArgumentOutOfRangeException` for out-of-range options.

## Testing

See [Testing](./testing): the wrapper works over an in-memory fake as well.
