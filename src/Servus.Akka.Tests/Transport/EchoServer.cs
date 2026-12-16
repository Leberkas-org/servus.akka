using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;

namespace Servus.Akka.Tests.Transport;

/// <summary>A loopback TCP server on an ephemeral port that echoes everything back.</summary>
internal sealed class EchoServer : IDisposable
{
    private readonly Channel<ServerConnection> _accepted = Channel.CreateUnbounded<ServerConnection>();
    private readonly List<ServerConnection> _connections = [];
    private TcpListener? _listener;

    public EchoServer()
    {
        Start(port: 0);
    }

    public int Port { get; private set; }

    /// <summary>Waits for the next connection the server accepted.</summary>
    public async Task<ServerConnection> NextConnectionAsync()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        return await _accepted.Reader.ReadAsync(cts.Token);
    }

    public bool HasAcceptedConnection => _accepted.Reader.TryPeek(out _);

    /// <summary>Stops listening and resets every open connection, like a crashing peer.</summary>
    public void Stop()
    {
        _listener?.Stop();
        _listener = null;
        lock (_connections)
        {
            foreach (var connection in _connections)
            {
                connection.Reset();
            }

            _connections.Clear();
        }
    }

    /// <summary>Listens again on the same port.</summary>
    public void Restart() => Start(Port);

    public void Dispose() => Stop();

    private void Start(int port)
    {
        var listener = new TcpListener(IPAddress.Loopback, port);
        listener.Server.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
        listener.Start();
        Port = ((IPEndPoint)listener.LocalEndpoint).Port;
        _listener = listener;
        _ = AcceptLoopAsync(listener);
    }

    private async Task AcceptLoopAsync(TcpListener listener)
    {
        try
        {
            while (true)
            {
                var socket = await listener.AcceptSocketAsync();
                var connection = new ServerConnection(socket);
                lock (_connections)
                {
                    _connections.Add(connection);
                }

                _accepted.Writer.TryWrite(connection);
            }
        }
        catch (Exception e) when (e is SocketException or ObjectDisposedException)
        {
            // listener stopped
        }
    }
}

/// <summary>The server side of one accepted connection.</summary>
internal sealed class ServerConnection
{
    private readonly Socket _socket;
    private readonly TaskCompletionSource _closedByClient = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public ServerConnection(Socket socket)
    {
        _socket = socket;
        _ = EchoAsync();
    }

    /// <summary>Completes when the client closed its side of the connection.</summary>
    public Task ClosedByClient => _closedByClient.Task;

    /// <summary>Closes the connection normally (FIN).</summary>
    public void Close()
    {
        _socket.Shutdown(SocketShutdown.Both);
        _socket.Close();
    }

    /// <summary>Aborts the connection (RST).</summary>
    public void Reset()
    {
        try
        {
            _socket.LingerState = new LingerOption(true, 0);
            _socket.Close();
        }
        catch (ObjectDisposedException)
        {
            // already closed
        }
    }

    private async Task EchoAsync()
    {
        var buffer = new byte[4096];
        try
        {
            while (true)
            {
                var read = await _socket.ReceiveAsync(buffer, SocketFlags.None);
                if (read == 0)
                {
                    _closedByClient.TrySetResult();
                    return;
                }

                await _socket.SendAsync(buffer.AsMemory(0, read), SocketFlags.None);
            }
        }
        catch (Exception e) when (e is SocketException or ObjectDisposedException)
        {
            _closedByClient.TrySetResult();
        }
    }
}
