using Akka.IO;
using Servus.Akka.Transport;

namespace Servus.Akka.Tests.Transport;

public class ReconnectingTransportTests : TransportTestBase
{
    private static readonly ConnectTransport Connect = new(new TcpTransportOptions { Host = "device", Port = 4711 });

    private static readonly ReconnectOptions Fast = new()
    {
        InitialDelay = TimeSpan.FromMilliseconds(5), MaxDelay = TimeSpan.FromMilliseconds(20), Jitter = false
    };

    private TransportProbe Run(FakeTransport fake, ReconnectOptions? options = null) =>
        TransportProbe.Run(ReconnectingTransport.Wrap(fake, options ?? Fast), Sys);

    [Fact]
    public async Task UnplannedDrop_ReconnectsWithoutAnyMessageFromAbove()
    {
        var fake = new FakeTransport();
        var probe = Run(fake);
        fake.AcceptNextConnect();
        fake.Drop(DisconnectReason.Transient);
        fake.AcceptNextConnect();

        await probe.SendAsync(Connect);

        await probe.ExpectAsync<TransportConnected>();
        Assert.Equal(DisconnectReason.Transient, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
        Assert.Equal(new TransportReconnecting(1, TimeSpan.Zero), await probe.ExpectAsync<TransportReconnecting>());
        await probe.ExpectAsync<TransportConnected>();
        Assert.Equal([Connect, Connect], await ReadOutbound(fake, 2));
    }

    [Fact]
    public async Task RequestedDisconnect_DoesNotReconnect()
    {
        var fake = new FakeTransport();
        var probe = Run(fake);
        fake.AcceptNextConnect();
        await probe.SendAsync(Connect);
        await probe.ExpectAsync<TransportConnected>();

        await probe.SendAsync(new DisconnectTransport());

        Assert.Equal(DisconnectReason.Graceful, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
        await probe.ExpectNoMessageAsync();
        Assert.Equal([Connect, new DisconnectTransport()], await ReadOutbound(fake, 2));
        Assert.False(fake.Outbound.TryRead(out _));
    }

    [Fact]
    public async Task GracefulDropFromBelow_DoesNotReconnect()
    {
        var fake = new FakeTransport();
        var probe = Run(fake);
        fake.AcceptNextConnect();
        fake.Drop(DisconnectReason.Graceful);

        await probe.SendAsync(Connect);

        await probe.ExpectAsync<TransportConnected>();
        await probe.ExpectAsync<TransportDisconnected>();
        await probe.ExpectNoMessageAsync();
    }

    [Fact]
    public async Task FatalError_IsPassedOnAndNotRetried()
    {
        var fake = new FakeTransport();
        var probe = Run(fake);
        fake.RefuseNextConnect(new ArgumentException("bad host"), fatal: true);

        await probe.SendAsync(Connect);

        Assert.True((await probe.ExpectAsync<TransportError>()).Fatal);
        await probe.ExpectAsync<TransportDisconnected>();
        await probe.ExpectNoMessageAsync();
        Assert.Equal([Connect], await ReadOutbound(fake, 1));
        Assert.False(fake.Outbound.TryRead(out _));
    }

    [Fact]
    public async Task MaxAttempts_GivesUpWithOneFatalError()
    {
        var fake = new FakeTransport();
        var probe = Run(fake, Fast with { MaxAttempts = 3 });
        fake.AcceptNextConnect();
        fake.Drop(DisconnectReason.Transient);
        for (var i = 0; i < 3; i++)
        {
            fake.RefuseNextConnect(new IOException("refused"));
        }

        await probe.SendAsync(Connect);

        await probe.ExpectAsync<TransportConnected>();
        await probe.ExpectAsync<TransportDisconnected>();
        for (var attempt = 1; attempt <= 3; attempt++)
        {
            Assert.Equal(attempt, (await probe.ExpectAsync<TransportReconnecting>()).Attempt);
            Assert.False((await probe.ExpectAsync<TransportError>()).Fatal);
            Assert.Equal(DisconnectReason.Error, (await probe.ExpectAsync<TransportDisconnected>()).Reason);
        }

        var giveUp = await probe.ExpectAsync<TransportError>();
        Assert.True(giveUp.Fatal);
        Assert.Equal(3, Assert.IsType<ReconnectFailedException>(giveUp.Exception).Attempts);
        await probe.ExpectNoMessageAsync();
        Assert.Equal(4, (await ReadOutbound(fake, 4)).Count(m => m is ConnectTransport));
        Assert.False(fake.Outbound.TryRead(out _));
    }

    [Fact]
    public async Task WithoutMaxAttempts_KeepsTryingUntilConnected()
    {
        var fake = new FakeTransport();
        var probe = Run(fake);
        for (var i = 0; i < 10; i++)
        {
            fake.RefuseNextConnect(new IOException("refused"));
        }

        fake.AcceptNextConnect();

        await probe.SendAsync(Connect);

        Assert.Equal(10, await CountReconnectingUntilConnected(probe));
    }

    [Fact]
    public async Task InitialConnectFailure_IsRetriedToo()
    {
        var fake = new FakeTransport();
        var probe = Run(fake);
        fake.RefuseNextConnect(new IOException("refused"));
        fake.AcceptNextConnect();

        await probe.SendAsync(Connect);

        await probe.ExpectAsync<TransportError>();
        await probe.ExpectAsync<TransportDisconnected>();
        await probe.ExpectAsync<TransportReconnecting>();
        await probe.ExpectAsync<TransportConnected>();
    }

    [Fact]
    public async Task Replay_WritesHeldDataInOrderAfterConnected()
    {
        var fake = new FakeTransport();
        var probe = Run(fake);
        fake.AcceptNextConnect();
        fake.Drop(DisconnectReason.Transient);
        await probe.SendAsync(Connect);
        await probe.ExpectAsync<TransportConnected>();
        await probe.ExpectAsync<TransportDisconnected>();
        await probe.ExpectAsync<TransportReconnecting>(); // the attempt now waits for the fake to answer

        await probe.SendAsync("first");
        await probe.SendAsync("second");
        fake.AcceptNextConnect();

        await probe.ExpectAsync<TransportConnected>(); // and no "not connected" error before it
        var outbound = await ReadOutbound(fake, 4);
        Assert.Equal([Connect, Connect], outbound.Take(2));
        Assert.Equal(["first", "second"], outbound.Skip(2).Select(m => ((TransportData)m).Data.ToString()));
    }

    [Fact]
    public async Task BufferOverflow_KeepsTheHeldMessagesAndReportsTheLoss()
    {
        var fake = new FakeTransport();
        var probe = Run(fake, Fast with { BufferSize = 16 });
        await probe.SendAsync(Connect); // stays pending: nothing scripted yet

        for (var i = 1; i <= 17; i++)
        {
            await probe.SendAsync($"m{i:00}");
        }

        var overflow = await probe.ExpectAsync<TransportError>();
        Assert.False(overflow.Fatal);
        Assert.Equal(1, Assert.IsType<TransportDataDiscardedException>(overflow.Exception).Count);

        fake.AcceptNextConnect();
        await probe.ExpectAsync<TransportConnected>();
        var data = (await ReadOutbound(fake, 17)).Skip(1).Select(m => ((TransportData)m).Data.ToString());
        Assert.Equal(Enumerable.Range(1, 16).Select(i => $"m{i:00}"), data);
    }

    [Fact]
    public async Task DropPolicy_DiscardsDataSentWhileDisconnected()
    {
        var fake = new FakeTransport();
        var probe = Run(fake, Fast with { BufferPolicy = ReconnectBufferPolicy.Drop });
        await probe.SendAsync(Connect);

        await probe.SendAsync("lost");

        Assert.IsType<TransportDataDiscardedException>((await probe.ExpectAsync<TransportError>()).Exception);
        fake.AcceptNextConnect();
        await probe.ExpectAsync<TransportConnected>();
        await probe.SendAsync("sent");
        Assert.Equal([Connect, new TransportData(ByteString.FromString("sent"))], await ReadOutbound(fake, 2));
    }

    [Fact]
    public async Task GivingUp_DiscardsHeldDataAndReportsTheCount()
    {
        var fake = new FakeTransport();
        var probe = Run(fake, Fast with { MaxAttempts = 1, BufferSize = 2 });
        fake.RefuseNextConnect(new IOException("refused"));
        await probe.SendAsync(Connect);
        await probe.ExpectAsync<TransportError>();
        await probe.ExpectAsync<TransportDisconnected>();
        await probe.ExpectAsync<TransportReconnecting>(); // attempt 1 waits for the fake

        await probe.SendAsync("a");
        await probe.SendAsync("b");
        await probe.SendAsync("c"); // overflows: once its error is seen, "a" and "b" are held for sure
        Assert.IsType<TransportDataDiscardedException>((await probe.ExpectAsync<TransportError>()).Exception);
        fake.RefuseNextConnect(new IOException("refused"));

        await probe.ExpectAsync<TransportError>();
        await probe.ExpectAsync<TransportDisconnected>();
        var giveUp = await probe.ExpectAsync<TransportError>();
        Assert.True(giveUp.Fatal);
        Assert.Equal(2, Assert.IsType<ReconnectFailedException>(giveUp.Exception).DiscardedMessages);
    }

    [Fact]
    public void Wrap_RejectsInvalidOptions()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ReconnectingTransport.Wrap(new FakeTransport(), new ReconnectOptions { Multiplier = 0.5 }));
    }

    private static async Task<int> CountReconnectingUntilConnected(TransportProbe probe)
    {
        var count = 0;
        while (true)
        {
            switch (await probe.NextAsync())
            {
                case TransportReconnecting:
                    count++;
                    break;
                case TransportConnected:
                    return count;
            }
        }
    }

    private static async Task<List<ITransportOutbound>> ReadOutbound(FakeTransport fake, int count)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var messages = new List<ITransportOutbound>();
        while (messages.Count < count)
        {
            messages.Add(await fake.Outbound.ReadAsync(cts.Token));
        }

        return messages;
    }
}
