using System.Net;
using System.Net.Sockets;
using Akka.IO;
using Akka.Streams.Dsl;
using Servus.Akka.Transport;
using StreamTcp = Akka.Streams.Dsl.Tcp;

namespace Servus.Akka.Tests.Transport;

public class TcpTransportTests : TransportTestBase
{
    private static ConnectTransport ConnectTo(int port, string host = "127.0.0.1", TimeSpan? idleTimeout = null) =>
        new(new TcpTransportOptions { Host = host, Port = port, IdleTimeout = idleTimeout });

    private TransportProbe RunTcp() => TransportProbe.Run(new TcpTransport(Sys), Sys);

    [Fact]
    public async Task Connect_EmitsConnectedWithEndpoints_AndDataRoundTripsInOrder()
    {
        using var server = new EchoServer();
        var probe = RunTcp();

        await probe.SendAsync(ConnectTo(server.Port));
        var connected = await probe.ExpectAsync<TransportConnected>();
        await probe.SendAsync("hello ");
        await probe.SendAsync("in ");
        await probe.SendAsync("order");

        Assert.Equal(server.Port, ((IPEndPoint)connected.Info.Remote).Port);
        Assert.NotEqual(0, ((IPEndPoint)connected.Info.Local).Port);
        Assert.Equal("hello in order", await probe.ReadTextAsync(14));
    }

    [Fact]
    public async Task Connect_ByHostName_ResolvesAndConnects()
    {
        using var server = new EchoServer();
        var probe = RunTcp();

        await probe.SendAsync(ConnectTo(server.Port, host: "localhost"));

        await probe.ExpectAsync<TransportConnected>();
    }

    [Fact]
    public async Task NoConnect_OpensNoSocketAndEmitsNothing()
    {
        using var server = new EchoServer();
        var probe = RunTcp();

        await probe.ExpectNoMessageAsync();
        Assert.False(server.HasAcceptedConnection);
    }

    [Fact]
    public async Task DataBeforeConnect_EmitsNonFatalErrorAndKeepsRunning()
    {
        using var server = new EchoServer();
        var probe = RunTcp();

        await probe.SendAsync("too early");
        Assert.False((await probe.ExpectAsync<TransportError>()).Fatal);

        await probe.SendAsync(ConnectTo(server.Port));
        await probe.ExpectAsync<TransportConnected>();
    }

    [Fact]
    public async Task ConnectWhileConnected_EmitsNonFatalError()
    {
        using var server = new EchoServer();
        var probe = RunTcp();
        await probe.SendAsync(ConnectTo(server.Port));
        await probe.ExpectAsync<TransportConnected>();

        await probe.SendAsync(ConnectTo(server.Port));

        Assert.False((await probe.ExpectAsync<TransportError>()).Fatal);
    }

    [Fact]
    public async Task Disconnect_ClosesSocketAndEmitsGraceful()
    {
        using var server = new EchoServer();
        var probe = RunTcp();
        await probe.SendAsync(ConnectTo(server.Port));
        await probe.ExpectAsync<TransportConnected>();
        var serverSide = await server.NextConnectionAsync();

        await probe.SendAsync(new DisconnectTransport());

        Assert.Equal(DisconnectReason.Graceful, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
        await serverSide.ClosedByClient.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Disconnect_WithReason_ReportsThatReason()
    {
        using var server = new EchoServer();
        var probe = RunTcp();
        await probe.SendAsync(ConnectTo(server.Port));
        await probe.ExpectAsync<TransportConnected>();

        await probe.SendAsync(new DisconnectTransport(DisconnectReason.Evicted));

        Assert.Equal(DisconnectReason.Evicted, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
    }

    [Fact]
    public async Task DisconnectDuringPendingRead_EmitsOnlyGraceful_AndASecondConnectWorks()
    {
        using var server = new EchoServer();
        var probe = RunTcp();
        await probe.SendAsync(ConnectTo(server.Port));
        await probe.ExpectAsync<TransportConnected>();
        await probe.SendAsync("ping");
        Assert.Equal("ping", await probe.ReadTextAsync(4)); // the transport is now waiting on the next read

        await probe.SendAsync(new DisconnectTransport());
        Assert.Equal(DisconnectReason.Graceful, (await probe.ExpectAsync<TransportDisconnected>()).Reason);

        await probe.SendAsync(ConnectTo(server.Port));
        await probe.ExpectAsync<TransportConnected>();
        await probe.SendAsync("again");
        Assert.Equal("again", await probe.ReadTextAsync(5));
        await probe.ExpectNoMessageAsync();
    }

    [Fact]
    public async Task PeerClose_EmitsTransient_AndTheTransportStaysReady()
    {
        using var server = new EchoServer();
        var probe = RunTcp();
        await probe.SendAsync(ConnectTo(server.Port));
        await probe.ExpectAsync<TransportConnected>();

        (await server.NextConnectionAsync()).Close();

        Assert.Equal(DisconnectReason.Transient, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
        await probe.SendAsync(ConnectTo(server.Port));
        await probe.ExpectAsync<TransportConnected>();
    }

    [Fact]
    public async Task PeerReset_EmitsNonFatalErrorThenTransient()
    {
        using var server = new EchoServer();
        var probe = RunTcp();
        await probe.SendAsync(ConnectTo(server.Port));
        await probe.ExpectAsync<TransportConnected>();

        (await server.NextConnectionAsync()).Reset();

        Assert.False((await probe.ExpectAsync<TransportError>()).Fatal);
        Assert.Equal(DisconnectReason.Transient, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
    }

    [Fact]
    public async Task ConnectionRefused_EmitsNonFatalErrorThenDisconnected()
    {
        var probe = RunTcp();

        await probe.SendAsync(ConnectTo(UnusedPort()));

        Assert.False((await probe.ExpectAsync<TransportError>()).Fatal);
        Assert.Equal(DisconnectReason.Error, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
    }

    [Fact]
    public async Task UnresolvableHost_EmitsFatalError()
    {
        var probe = RunTcp();

        await probe.SendAsync(ConnectTo(80, host: "does-not-exist.invalid"));

        var error = await probe.ExpectAsync<TransportError>();
        Assert.True(error.Fatal, error.Exception.ToString());
        Assert.Equal(DisconnectReason.Error, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
    }

    [Fact]
    public async Task InvalidOptions_EmitFatalError()
    {
        var probe = RunTcp();

        await probe.SendAsync(ConnectTo(0));

        var error = await probe.ExpectAsync<TransportError>();
        Assert.True(error.Fatal);
        Assert.IsType<ArgumentOutOfRangeException>(error.Exception);
        Assert.Equal(DisconnectReason.Error, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
    }

    [Fact]
    public async Task ConnectTimeout_EmitsTimeout()
    {
        // A connection flow that never connects stands in for a host that does not answer.
        var neverConnects = new TcpTransport((_, _) =>
            Flow.Create<ByteString>().Where(_ => false)
                .MapMaterializedValue(_ => new TaskCompletionSource<StreamTcp.OutgoingConnection>().Task));
        var probe = TransportProbe.Run(neverConnects, Sys);

        await probe.SendAsync(new ConnectTransport(new TcpTransportOptions
        {
            Host = "127.0.0.1", Port = 9, ConnectTimeout = TimeSpan.FromMilliseconds(200)
        }));

        Assert.Equal(DisconnectReason.Timeout, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
        await probe.ExpectNoMessageAsync();
    }

    [Fact]
    public async Task IdleTimeout_ClosesQuietConnectionWithTimeout()
    {
        using var server = new EchoServer();
        var probe = RunTcp();

        await probe.SendAsync(ConnectTo(server.Port, idleTimeout: TimeSpan.FromMilliseconds(300)));
        await probe.ExpectAsync<TransportConnected>();
        var serverSide = await server.NextConnectionAsync();

        Assert.Equal(DisconnectReason.Timeout, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
        await serverSide.ClosedByClient.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task DownstreamCancel_ClosesTheSocket()
    {
        using var server = new EchoServer();
        var probe = RunTcp();
        await probe.SendAsync(ConnectTo(server.Port));
        await probe.ExpectAsync<TransportConnected>();
        var serverSide = await server.NextConnectionAsync();

        probe.CancelOutput();

        await serverSide.ClosedByClient.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task UpstreamComplete_DisconnectsGracefullyAndClosesTheSocket()
    {
        using var server = new EchoServer();
        var probe = RunTcp();
        await probe.SendAsync(ConnectTo(server.Port));
        await probe.ExpectAsync<TransportConnected>();
        var serverSide = await server.NextConnectionAsync();

        probe.CompleteInput();

        Assert.Equal(DisconnectReason.Graceful, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
        await serverSide.ClosedByClient.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
    }

    private static int UnusedPort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }
}
