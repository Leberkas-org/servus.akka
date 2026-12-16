using System.Net.Sockets;
using Servus.Akka.Transport;

namespace Servus.Akka.Tests.Transport;

public class TransportErrorsTests
{
    public static IEnumerable<TheoryDataRow<Exception>> TeardownExceptions =>
    [
        new(new OperationCanceledException()),
        new(new TaskCanceledException()),
        new(new SocketException((int)SocketError.ConnectionReset)),
        new(new IOException("broken pipe")),
        new(new ObjectDisposedException("socket"))
    ];

    [Theory]
    [MemberData(nameof(TeardownExceptions))]
    public void IsTeardown_ForTeardownExceptions_ReturnsTrue(Exception exception)
    {
        Assert.True(TransportErrors.IsTeardown(exception));
    }

    [Fact]
    public void IsTeardown_ForInvalidOperation_ReturnsFalse()
    {
        Assert.False(TransportErrors.IsTeardown(new InvalidOperationException()));
    }
}
