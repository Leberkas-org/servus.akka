namespace Servus.Akka.Transport;

/// <summary>Reported by <see cref="ReconnectingTransport"/> in a fatal <see cref="TransportError"/> when it gives up.</summary>
public sealed class ReconnectFailedException(int attempts, int discardedMessages)
    : Exception($"Gave up reconnecting after {attempts} attempt(s); {discardedMessages} held data message(s) were discarded.")
{
    /// <summary>How many reconnect attempts were made.</summary>
    public int Attempts { get; } = attempts;

    /// <summary>How many held data messages were discarded.</summary>
    public int DiscardedMessages { get; } = discardedMessages;
}

/// <summary>Reported in a non-fatal <see cref="TransportError"/> when data sent from above was not written.</summary>
public sealed class TransportDataDiscardedException(int count, string reason)
    : Exception($"{count} data message(s) discarded: {reason}")
{
    /// <summary>How many data messages were discarded.</summary>
    public int Count { get; } = count;
}
