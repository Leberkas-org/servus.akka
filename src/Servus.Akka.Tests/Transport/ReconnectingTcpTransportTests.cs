using Servus.Akka.Transport;

namespace Servus.Akka.Tests.Transport;

public class ReconnectingTcpTransportTests : TransportTestBase
{
    [Fact]
    public async Task ServerRestart_ReplaysDataSentDuringTheOutage()
    {
        using var server = new EchoServer();
        var transport = ReconnectingTransport.Wrap(new TcpTransport(Sys), new ReconnectOptions
        {
            InitialDelay = TimeSpan.FromMilliseconds(50), MaxDelay = TimeSpan.FromMilliseconds(200), Jitter = false
        });
        var probe = TransportProbe.Run(transport, Sys);

        await probe.SendAsync(new ConnectTransport(new TcpTransportOptions { Host = "127.0.0.1", Port = server.Port }));
        await probe.ExpectAsync<TransportConnected>();
        await probe.SendAsync("before|");
        Assert.Equal("before|", await probe.ReadTextAsync(7));

        server.Stop();
        await probe.SkipUntilAsync<TransportDisconnected>();
        await probe.SkipUntilAsync<TransportReconnecting>();
        await probe.SendAsync("during outage");
        server.Restart();

        await probe.SkipUntilAsync<TransportConnected>(TimeSpan.FromSeconds(30));
        Assert.Equal("during outage", await probe.ReadTextAsync(13));
    }
}
