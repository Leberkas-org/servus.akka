using System.Threading.Channels;
using Akka;
using Akka.Actor;
using Akka.IO;
using Akka.Streams;
using Akka.Streams.Dsl;
using Servus.Akka.Transport;

namespace Servus.Akka.Tests.Transport;

/// <summary>Runs a transport flow between a queue the test writes to and a channel the test reads from.</summary>
internal sealed class TransportProbe
{
    private static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(10);

    private readonly ISourceQueueWithComplete<ITransportOutbound> _queue;
    private readonly UniqueKillSwitch _killSwitch;
    private readonly Channel<ITransportInbound> _inbound = Channel.CreateUnbounded<ITransportInbound>();

    private TransportProbe(Flow<ITransportOutbound, ITransportInbound, NotUsed> transport, IMaterializer materializer)
    {
        (_queue, _killSwitch) = Source.Queue<ITransportOutbound>(64, OverflowStrategy.Backpressure)
            .Via(transport)
            .ViaMaterialized(KillSwitches.Single<ITransportInbound>(), Keep.Both)
            .To(Sink.ForEach<ITransportInbound>(m => _inbound.Writer.TryWrite(m)))
            .Run(materializer);
    }

    public static TransportProbe Run(ITransportFactory factory, ActorSystem system) =>
        new(factory.Create(), system.Materializer());

    public async Task SendAsync(ITransportOutbound message)
    {
        var result = await _queue.OfferAsync(message);
        Assert.IsType<QueueOfferResult.Enqueued>(result);
    }

    public Task SendAsync(string text) => SendAsync(new TransportData(ByteString.FromString(text)));

    /// <summary>Completes the input side, as if the code above finished.</summary>
    public void CompleteInput() => _queue.Complete();

    /// <summary>Cancels the transport from below, as if the code above stopped reading.</summary>
    public void CancelOutput() => _killSwitch.Shutdown();

    public async Task<ITransportInbound> NextAsync(TimeSpan? timeout = null)
    {
        using var cts = new CancellationTokenSource(timeout ?? DefaultTimeout);
        try
        {
            return await _inbound.Reader.ReadAsync(cts.Token);
        }
        catch (OperationCanceledException)
        {
            throw new TimeoutException("No message from the transport within the timeout.");
        }
    }

    public async Task<T> ExpectAsync<T>(TimeSpan? timeout = null) where T : ITransportInbound
    {
        var message = await NextAsync(timeout);
        return Assert.IsType<T>(message);
    }

    /// <summary>Skips messages until one of type <typeparamref name="T"/> arrives.</summary>
    public async Task<T> SkipUntilAsync<T>(TimeSpan? timeout = null) where T : ITransportInbound
    {
        while (true)
        {
            if (await NextAsync(timeout) is T match)
            {
                return match;
            }
        }
    }

    /// <summary>Waits a short while and fails if any message arrives. Only used for "nothing happens" checks.</summary>
    public async Task ExpectNoMessageAsync(TimeSpan? window = null)
    {
        await Task.Delay(window ?? TimeSpan.FromMilliseconds(300));
        Assert.False(_inbound.Reader.TryRead(out var message), $"Unexpected message: {message}");
    }

    /// <summary>Reads data messages until <paramref name="length"/> bytes arrived; any other message fails.</summary>
    public async Task<string> ReadTextAsync(int length)
    {
        var builder = ByteString.Empty;
        while (builder.Count < length)
        {
            builder = builder.Concat((await ExpectAsync<TransportData>()).Data);
        }

        return builder.ToString();
    }
}
