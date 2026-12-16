# Spec Delta

## Purpose

A small TCP client transport for Akka.Streams that reports the connection lifecycle as messages in the stream, so protocol code above it can react to connects, disconnects and errors without owning sockets.

## ADDED Requirements

### Requirement: Lifecycle travels in the stream
A transport SHALL be a stream stage that accepts outbound messages (connect, disconnect, data) and emits inbound messages (connected, disconnected, error, data). A transport SHALL NOT open a connection before it receives a connect message.

#### Scenario: Connect reports the endpoints
- **WHEN** a connect message for a reachable host and port is sent
- **THEN** the transport emits a connected message carrying the local and remote endpoints before any inbound data

#### Scenario: No implicit connection
- **WHEN** the transport is materialized and no connect message has been sent
- **THEN** no socket is opened and no inbound message is emitted

### Requirement: Data is delivered in order without loss
While connected, the transport SHALL write outbound data to the socket in the order it was sent and SHALL emit received bytes as data messages in the order they arrived. Data messages SHALL own their bytes; callers SHALL NOT have to return or release them.

#### Scenario: Round trip
- **WHEN** data is sent and the peer echoes it back
- **THEN** the same bytes arrive as one or more inbound data messages, in order

#### Scenario: Data before connect
- **WHEN** data is sent while no connection is open
- **THEN** the transport emits an error that is not fatal and does not drop the stream

### Requirement: Disconnects carry a reason
The transport SHALL emit exactly one disconnected message for every connection that ends, with a reason of graceful, timeout, error, evicted or transient. The transport stage SHALL keep running after a disconnect so a later connect message can open a new connection.

#### Scenario: Local disconnect
- **WHEN** a disconnect message is sent while connected
- **THEN** the socket is closed and the transport emits a disconnected message with reason graceful

#### Scenario: Peer closes
- **WHEN** the peer closes the connection
- **THEN** the transport emits a disconnected message and stays ready for another connect message

#### Scenario: Connect timeout
- **WHEN** a connect message is sent to a host that does not answer within the configured connect timeout
- **THEN** the transport emits a disconnected message with reason timeout

#### Scenario: Idle timeout
- **WHEN** an idle timeout is configured and no data flows in either direction for that long
- **THEN** the transport closes the connection and emits a disconnected message with reason timeout

### Requirement: Errors say whether they are fatal
The transport SHALL report failures as error messages that carry the exception and a fatal flag. A fatal error SHALL mean that retrying with the same options cannot succeed (for example an unresolvable host or invalid options); connection refusals, resets and timeouts SHALL NOT be fatal.

#### Scenario: Connection refused
- **WHEN** a connect message targets a port with no listener
- **THEN** the transport emits an error that is not fatal, followed by a disconnected message

#### Scenario: Unresolvable host
- **WHEN** a connect message targets a host name that cannot be resolved
- **THEN** the transport emits an error marked fatal

### Requirement: Teardown is not a failure
The library SHALL expose a check that classifies an exception as normal teardown when it is a cancellation, socket, IO or object-disposed exception. Exceptions raised while the transport closes a connection it was asked to close SHALL NOT be reported as error messages.

#### Scenario: Closing during a pending read
- **WHEN** a disconnect message is sent while a read is pending
- **THEN** only a disconnected message with reason graceful is emitted, no error

#### Scenario: Classification
- **WHEN** the check is given an `ObjectDisposedException`
- **THEN** it reports teardown, and for an `InvalidOperationException` it reports no teardown

### Requirement: Replaceable in tests
Everything built on a transport, including the reconnecting transport, SHALL accept any implementation of the transport contract, so tests can substitute an in-memory peer. The package SHALL NOT ship test helpers.

#### Scenario: Reconnect over an in-memory peer
- **WHEN** a test wraps an in-memory transport with the reconnecting transport and the in-memory peer drops the connection with reason transient
- **THEN** the test observes a disconnected message with reason transient followed by a reconnect attempt, without any socket being opened

#### Scenario: No test code in the package
- **WHEN** the package is built
- **THEN** it contains no fake or other test-only types
