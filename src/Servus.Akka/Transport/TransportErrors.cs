using System.Net.Sockets;

namespace Servus.Akka.Transport;

/// <summary>Helpers for classifying exceptions that show up around connections.</summary>
public static class TransportErrors
{
    /// <summary>
    /// Returns <c>true</c> when the exception is what normally happens while a connection is torn down:
    /// a cancellation, a socket, an IO or an object-disposed exception. Code that closes a connection on
    /// purpose can ignore these instead of reporting them as failures.
    /// </summary>
    public static bool IsTeardown(Exception exception) => exception is
        OperationCanceledException or
        SocketException or
        IOException or
        ObjectDisposedException;
}
