# Spec Delta

## Purpose

Automatic reconnection for any transport with the in-stream lifecycle contract, so code above it gets a connection that heals itself and a clear signal when it gives up.

## ADDED Requirements

### Requirement: Reconnect after unplanned disconnects
A reconnecting transport SHALL wrap any transport with the lifecycle contract. After an unplanned disconnect (any reason other than graceful) or a non-fatal error it SHALL try to connect again with the last connect options. It SHALL NOT reconnect after a disconnect that was requested from above or after a fatal error.

#### Scenario: Peer restarts
- **WHEN** the connection drops with reason transient and the peer is reachable again
- **THEN** the reconnecting transport emits disconnected, then connected again, without any message from above

#### Scenario: Requested disconnect
- **WHEN** a disconnect message is sent from above
- **THEN** the transport disconnects and makes no further connect attempt until a new connect message arrives

#### Scenario: Fatal error
- **WHEN** the inner transport reports a fatal error
- **THEN** no reconnect is attempted and the error is passed on

### Requirement: Backoff between attempts
The first reconnect attempt SHALL start immediately. Each later attempt SHALL wait an exponentially growing delay from a configurable initial delay and multiplier, capped at a configurable maximum, with symmetric random jitter of a configurable fraction, and never less than 1 ms. The delay sequence SHALL be reproducible when given a seeded random source.

#### Scenario: Growth and cap
- **WHEN** initial delay is 100 ms, multiplier 2, maximum 1 s and jitter 0
- **THEN** the delays before attempts 2, 3, 4, 5 and 6 are 100, 200, 400, 800 and 1000 ms

#### Scenario: Jitter bounds
- **WHEN** jitter is 0.2 and the unjittered delay is 1 s
- **THEN** every computed delay lies between 800 ms and 1200 ms

### Requirement: Attempts are visible and can be limited
The reconnecting transport SHALL emit a reconnecting message before each attempt carrying the attempt number and the delay. When an optional maximum number of attempts is reached without success it SHALL emit an error marked fatal and stop reconnecting.

#### Scenario: Giving up
- **WHEN** the maximum is 3 and the peer stays unreachable
- **THEN** three reconnecting messages are emitted, followed by one fatal error, and no fourth attempt is made

#### Scenario: Unlimited by default
- **WHEN** no maximum is configured
- **THEN** attempts continue until a connection succeeds or a disconnect is requested from above

### Requirement: Data sent while disconnected
Data sent from above while a reconnect is pending SHALL be held in a bounded buffer of configurable size. With the replay policy the buffered data SHALL be written in order right after the next connected message; with the drop policy it SHALL be discarded. When the buffer is full, further data SHALL be discarded and reported with a non-fatal error; when reconnecting gives up, all held data SHALL be discarded and the fatal error SHALL report how many messages were lost.

#### Scenario: Replay after reconnect
- **WHEN** the policy is replay and two data messages are sent while reconnecting
- **THEN** both are written to the new connection in order, after the connected message

#### Scenario: Buffer overflow
- **WHEN** the buffer holds 16 messages and a 17th is sent while reconnecting
- **THEN** the 17th is discarded, the 16 held messages are kept, and a non-fatal error reports the loss
