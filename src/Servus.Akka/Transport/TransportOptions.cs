namespace Servus.Akka.Transport;

/// <summary>Where and how a transport connects. Each transport has its own subtype.</summary>
public abstract record TransportOptions
{
    /// <summary>Host name or IP address to connect to.</summary>
    public required string Host { get; init; }

    /// <summary>Port to connect to (1 to 65535).</summary>
    public required int Port { get; init; }

    /// <summary>How long name resolution plus connecting may take before the attempt ends with <see cref="DisconnectReason.Timeout"/>. 10 seconds by default.</summary>
    public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>When set, the connection is closed with <see cref="DisconnectReason.Timeout"/> once no bytes flowed in either direction for this long.</summary>
    public TimeSpan? IdleTimeout { get; init; }
}

/// <summary>Options for <see cref="TcpTransport"/>: a plain TCP client connection.</summary>
public sealed record TcpTransportOptions : TransportOptions;
