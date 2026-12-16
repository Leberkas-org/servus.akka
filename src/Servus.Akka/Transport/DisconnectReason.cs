namespace Servus.Akka.Transport;

/// <summary>Why a connection ended.</summary>
public enum DisconnectReason
{
    /// <summary>Closed on request from above.</summary>
    Graceful,

    /// <summary>The connect timeout or the idle timeout expired.</summary>
    Timeout,

    /// <summary>The connection could not be opened, for example because it was refused or the options are invalid.</summary>
    Error,

    /// <summary>Closed to make room for another connection. Not used by the TCP transport itself.</summary>
    Evicted,

    /// <summary>The peer closed or reset an open connection; trying again may well succeed.</summary>
    Transient
}
