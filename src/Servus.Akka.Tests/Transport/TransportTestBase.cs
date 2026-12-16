using Akka.Actor;

namespace Servus.Akka.Tests.Transport;

/// <summary>A fresh actor system per test.</summary>
public abstract class TransportTestBase : IAsyncDisposable
{
    // Akka IO retries a failed connect finish-connect-retries times (5 by default). A refused loopback connect
    // takes about 2 s on Windows, so without this a refusal takes about 12 s there.
    private const string Config = """
        akka.loglevel = WARNING
        akka.io.tcp.finish-connect-retries = 0
        """;

    protected ActorSystem Sys { get; } = ActorSystem.Create("transport-test", Config);

    public async ValueTask DisposeAsync()
    {
        await Sys.Terminate();
        GC.SuppressFinalize(this);
    }
}
