using System.Net;
using Akka.IO;
using Servus.Akka.Transport;

namespace Servus.Akka.Tests.Transport;

public class FakeTransportTests : TransportTestBase
{
    private static readonly ConnectTransport Connect = new(new TcpTransportOptions { Host = "device", Port = 60128 });

    [Fact]
    public async Task Connect_WhenAccepted_EmitsConnectedWithEndpoints()
    {
        var fake = new FakeTransport();
        var probe = TransportProbe.Run(fake, Sys);

        fake.AcceptNextConnect();
        await probe.SendAsync(Connect);

        var connected = await probe.ExpectAsync<TransportConnected>();
        Assert.Equal(new DnsEndPoint("device", 60128), connected.Info.Remote);
    }

    [Fact]
    public async Task Connect_WhenRefused_EmitsErrorThenDisconnected()
    {
        var fake = new FakeTransport();
        var probe = TransportProbe.Run(fake, Sys);
        var refusal = new IOException("refused");

        await probe.SendAsync(Connect);
        fake.RefuseNextConnect(refusal);

        var error = await probe.ExpectAsync<TransportError>();
        Assert.Same(refusal, error.Exception);
        Assert.False(error.Fatal);
        Assert.Equal(DisconnectReason.Error, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
    }

    [Fact]
    public async Task Data_FlowsInBothDirections()
    {
        var fake = new FakeTransport();
        var probe = TransportProbe.Run(fake, Sys);
        fake.AcceptNextConnect();
        fake.Push(ByteString.FromString("from peer"));

        await probe.SendAsync(Connect);
        await probe.ExpectAsync<TransportConnected>();
        await probe.SendAsync("to peer");

        Assert.Equal("from peer", await probe.ReadTextAsync(9));
        Assert.IsType<ConnectTransport>(await fake.Outbound.ReadAsync(TestContext.Current.CancellationToken));
        var sent = Assert.IsType<TransportData>(await fake.Outbound.ReadAsync(TestContext.Current.CancellationToken));
        Assert.Equal("to peer", sent.Data.ToString());
    }

    [Fact]
    public async Task Drop_EmitsConnectedThenDisconnectedWithTheScriptedReason()
    {
        var fake = new FakeTransport();
        var probe = TransportProbe.Run(fake, Sys);
        fake.AcceptNextConnect();
        fake.Drop(DisconnectReason.Transient);

        await probe.SendAsync(Connect);

        await probe.ExpectAsync<TransportConnected>();
        Assert.Equal(DisconnectReason.Transient, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
        await probe.ExpectNoMessageAsync();
    }

    [Fact]
    public async Task NoConnect_EmitsNothing()
    {
        var fake = new FakeTransport();
        var probe = TransportProbe.Run(fake, Sys);
        fake.AcceptNextConnect();
        fake.Push(ByteString.FromString("ignored until connected"));

        await probe.ExpectNoMessageAsync();
    }

    [Fact]
    public async Task EachConnection_EndsWithExactlyOneDisconnected()
    {
        var fake = new FakeTransport();
        var probe = TransportProbe.Run(fake, Sys);
        fake.AcceptNextConnect();
        fake.AcceptNextConnect();

        await probe.SendAsync(Connect);
        await probe.ExpectAsync<TransportConnected>();
        await probe.SendAsync(new DisconnectTransport());
        Assert.Equal(DisconnectReason.Graceful, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
        await probe.SendAsync(new DisconnectTransport());

        await probe.SendAsync(Connect);
        await probe.ExpectAsync<TransportConnected>();
        fake.Drop(DisconnectReason.Evicted);
        Assert.Equal(DisconnectReason.Evicted, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
        await probe.ExpectNoMessageAsync();
    }

    [Fact]
    public async Task DataBeforeConnect_EmitsNonFatalError()
    {
        var fake = new FakeTransport();
        var probe = TransportProbe.Run(fake, Sys);

        await probe.SendAsync("too early");

        Assert.False((await probe.ExpectAsync<TransportError>()).Fatal);
    }
}
