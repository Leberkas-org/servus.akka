using Akka.IO;

namespace Servus.Akka.Transport;

/// <summary>A message sent into a transport flow.</summary>
public interface ITransportOutbound;

/// <summary>A message emitted by a transport flow.</summary>
public interface ITransportInbound;

/// <summary>Opens a connection with the given options.</summary>
/// <param name="Options">Where and how to connect, for example a <see cref="TcpTransportOptions"/>.</param>
public sealed record ConnectTransport(TransportOptions Options) : ITransportOutbound;

/// <summary>Closes the current connection. The transport answers with a <see cref="TransportDisconnected"/> carrying the same reason.</summary>
/// <param name="Reason">The reason reported back; <see cref="DisconnectReason.Graceful"/> by default.</param>
public sealed record DisconnectTransport(DisconnectReason Reason = DisconnectReason.Graceful) : ITransportOutbound;

/// <summary>
/// Bytes to write (outbound) or bytes that were received (inbound). The bytes are an immutable
/// <see cref="ByteString"/>; nothing has to be returned or released.
/// </summary>
/// <param name="Data">The bytes.</param>
public sealed record TransportData(ByteString Data) : ITransportOutbound, ITransportInbound;

/// <summary>The connection is open. Always emitted before any inbound <see cref="TransportData"/> of that connection.</summary>
/// <param name="Info">The local and remote endpoints.</param>
public sealed record TransportConnected(ConnectionInfo Info) : ITransportInbound;

/// <summary>
/// A connection, or an attempt to open one, has ended. Emitted exactly once per <see cref="ConnectTransport"/>
/// that was accepted, whether the connection ever opened or not.
/// </summary>
/// <param name="Reason">Why it ended.</param>
public sealed record TransportDisconnected(DisconnectReason Reason) : ITransportInbound;

/// <summary>
/// Something went wrong. A fatal error means retrying with the same options cannot succeed
/// (for example an unresolvable host or invalid options); everything else is not fatal.
/// </summary>
/// <param name="Exception">What went wrong.</param>
/// <param name="Fatal">Whether retrying with the same options is pointless.</param>
public sealed record TransportError(Exception Exception, bool Fatal) : ITransportInbound;

/// <summary>Emitted by a reconnecting transport right before it waits <paramref name="Delay"/> and then tries to connect again.</summary>
/// <param name="Attempt">The attempt number, starting at 1 after each lost connection.</param>
/// <param name="Delay">How long the transport waits before the attempt.</param>
public sealed record TransportReconnecting(int Attempt, TimeSpan Delay) : ITransportInbound;
