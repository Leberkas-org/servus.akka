using Servus.Akka.Transport;

namespace Servus.Akka.Tests.Transport;

public class ReconnectDelayTests
{
    [Fact]
    public void FirstAttempt_IsImmediate()
    {
        Assert.Equal(TimeSpan.Zero, new ReconnectOptions().DelayBefore(1));
    }

    [Fact]
    public void LaterAttempts_GrowExponentially_UpToTheCap()
    {
        var options = new ReconnectOptions
        {
            InitialDelay = TimeSpan.FromMilliseconds(100), Multiplier = 2, MaxDelay = TimeSpan.FromSeconds(1), Jitter = false
        };

        var delays = Enumerable.Range(2, 5).Select(a => options.DelayBefore(a).TotalMilliseconds);

        Assert.Equal([100, 200, 400, 800, 1000], delays);
    }

    [Fact]
    public void Jitter_SpreadsByAQuarter_AndNeverExceedsTheCap()
    {
        var options = new ReconnectOptions { InitialDelay = TimeSpan.FromSeconds(1), MaxDelay = TimeSpan.FromSeconds(10) };

        var samples = Enumerable.Range(0, 1000).Select(_ => options.DelayBefore(2).TotalMilliseconds).ToList();

        Assert.All(samples, ms => Assert.InRange(ms, 750, 1250));
        Assert.True(samples.Distinct().Count() > 1, "jitter should spread the delays");
        Assert.All(Enumerable.Range(2, 50), a => Assert.True(options.DelayBefore(a) <= options.MaxDelay));
    }

    [Fact]
    public void HugeAttemptNumbers_StayAtTheCap()
    {
        var options = new ReconnectOptions { MaxDelay = TimeSpan.FromSeconds(30), Jitter = false };

        Assert.Equal(TimeSpan.FromSeconds(30), options.DelayBefore(100_000));
    }
}
