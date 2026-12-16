using Servus.Resilience;

namespace Servus.Akka.Transport;

/// <summary>What a reconnecting transport does with data sent while it is not connected.</summary>
public enum ReconnectBufferPolicy
{
    /// <summary>Hold the data (up to <see cref="ReconnectOptions.BufferSize"/> messages) and write it after the next connect.</summary>
    Replay,

    /// <summary>Discard the data right away and report each discarded message with a non-fatal error.</summary>
    Drop
}

/// <summary>Settings for <see cref="ReconnectingTransport"/>.</summary>
public sealed record ReconnectOptions
{
    /// <summary>Delay before the second attempt; the first attempt starts immediately. 100 ms by default.</summary>
    public TimeSpan InitialDelay { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Upper bound for the delay, jitter included. 30 seconds by default.</summary>
    public TimeSpan MaxDelay { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Factor by which the delay grows from one attempt to the next. 2 by default.</summary>
    public double Multiplier { get; init; } = 2.0;

    /// <summary>Spread each delay randomly by ±25 % so many clients do not retry in lockstep. On by default.</summary>
    public bool Jitter { get; init; } = true;

    /// <summary>Attempts after a lost connection before giving up with a fatal error; <c>null</c> (the default) means no limit.</summary>
    public int? MaxAttempts { get; init; }

    /// <summary>How many data messages are held while disconnected. 64 by default.</summary>
    public int BufferSize { get; init; } = 64;

    /// <summary>Whether held data is written after reconnecting or discarded. <see cref="ReconnectBufferPolicy.Replay"/> by default.</summary>
    public ReconnectBufferPolicy BufferPolicy { get; init; } = ReconnectBufferPolicy.Replay;


    /// <summary>
    /// How long to wait before reconnect attempt <paramref name="attempt"/> (starting at 1). The first attempt starts
    /// immediately; later ones follow <see cref="Backoff"/> from Servus: <c>InitialDelay × Multiplier^(attempt-2)</c>,
    /// capped at <see cref="MaxDelay"/>, with ±25 % jitter when <see cref="Jitter"/> is on.
    /// </summary>
    public TimeSpan DelayBefore(int attempt)
    {
        if (attempt <= 1)
        {
            return TimeSpan.Zero;
        }

        var policy = Backoff.Create(InitialDelay, Multiplier, MaxDelay);
        return Jitter ? policy.DelayWithJitter(attempt - 2) : policy.Delay(attempt - 2);
    }

    internal void Validate()
    {
        if (InitialDelay < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(InitialDelay), InitialDelay, "Must not be negative.");
        if (MaxDelay < InitialDelay)
            throw new ArgumentOutOfRangeException(nameof(MaxDelay), MaxDelay, "Must not be less than InitialDelay.");
        if (Multiplier < 1)
            throw new ArgumentOutOfRangeException(nameof(Multiplier), Multiplier, "Must be at least 1.");
        if (MaxAttempts < 1)
            throw new ArgumentOutOfRangeException(nameof(MaxAttempts), MaxAttempts, "Must be at least 1.");
        if (BufferSize < 0)
            throw new ArgumentOutOfRangeException(nameof(BufferSize), BufferSize, "Must not be negative.");
    }
}
