using System.Net;
using System.Net.Sockets;
using Akka;
using Akka.Actor;
using Akka.IO;
using Akka.Streams;
using Akka.Streams.Dsl;
using Akka.Streams.Stage;
using StreamTcp = Akka.Streams.Dsl.Tcp;

namespace Servus.Akka.Transport;

/// <summary>
/// A TCP client transport built on Akka.Streams' <c>TcpStream</c>. Send a <see cref="ConnectTransport"/> with
/// <see cref="TcpTransportOptions"/> to open a connection, <see cref="TransportData"/> to write and
/// <see cref="DisconnectTransport"/> to close it. The flow keeps running after a connection ends, so the next
/// <see cref="ConnectTransport"/> opens a new one.
/// </summary>
public sealed class TcpTransport : ITransportFactory
{
    private readonly ConnectionFlowFactory _connectionFlow;

    /// <summary>Creates a TCP transport that opens its connections through the given actor system.</summary>
    public TcpTransport(ActorSystem system)
        : this((endpoint, options) => system.TcpStream().OutgoingConnection(
            endpoint, halfClose: false, idleTimeout: options.IdleTimeout))
    {
    }

    /// <summary>For tests: replaces the real socket connection with any flow.</summary>
    internal TcpTransport(ConnectionFlowFactory connectionFlow)
    {
        _connectionFlow = connectionFlow;
    }

    /// <inheritdoc />
    public Flow<ITransportOutbound, ITransportInbound, NotUsed> Create() =>
        Flow.FromGraph(new TcpTransportStage(_connectionFlow));
}

/// <summary>Builds the byte flow of one TCP connection to a resolved endpoint.</summary>
internal delegate Flow<ByteString, ByteString, Task<StreamTcp.OutgoingConnection>> ConnectionFlowFactory(
    EndPoint endpoint, TransportOptions options);

/// <summary>
/// Owns at most one connection at a time. For each connection it resolves the host, then runs
/// <c>socket source → TCP flow → socket sink</c> through the sub-fusing materializer and talks to it via
/// <see cref="GraphStageLogic.SubSourceOutlet{T}"/> and <see cref="GraphStageLogic.SubSinkInlet{T}"/>.
/// Every callback carries the connection it belongs to; callbacks of a connection that already ended are ignored,
/// which is how failures raised while closing on request are kept quiet.
/// </summary>
internal sealed class TcpTransportStage(ConnectionFlowFactory connectionFlow)
    : GraphStage<FlowShape<ITransportOutbound, ITransportInbound>>
{
    private readonly ConnectionFlowFactory _connectionFlow = connectionFlow;
    private readonly Inlet<ITransportOutbound> _in = new("tcp-transport.in");
    private readonly Outlet<ITransportInbound> _out = new("tcp-transport.out");

    public override FlowShape<ITransportOutbound, ITransportInbound> Shape => new(_in, _out);

    protected override GraphStageLogic CreateLogic(Attributes inheritedAttributes) => new Logic(this);

    private sealed class Logic : TimerGraphStageLogic
    {
        private const string ConnectTimeoutTimer = "connect-timeout";

        private readonly TcpTransportStage _stage;
        private Action<(Connection, Task<IPEndPoint>)> _onResolved = null!;
        private Action<(Connection, Task<StreamTcp.OutgoingConnection>)> _onConnected = null!;

        /// <summary>The current connection or connection attempt; <c>null</c> while idle.</summary>
        private Connection? _connection;

        public Logic(TcpTransportStage stage) : base(stage.Shape)
        {
            _stage = stage;

            SetHandler(stage._in,
                onPush: () => OnCommand(Grab(stage._in)),
                onUpstreamFinish: () =>
                {
                    if (_connection is not null)
                    {
                        EndConnection(DisconnectReason.Graceful);
                    }

                    Complete(stage._out);
                });

            SetHandler(stage._out, onPull: PullSocket);
        }

        public override void PreStart()
        {
            _onResolved = GetAsyncCallback<(Connection, Task<IPEndPoint>)>(x => OnResolved(x.Item1, x.Item2));
            _onConnected = GetAsyncCallback<(Connection, Task<StreamTcp.OutgoingConnection>)>(x => OnConnected(x.Item1, x.Item2));
            Pull(_stage._in);
        }

        public override void PostStop() => _connection?.Close();

        private void OnCommand(ITransportOutbound command)
        {
            switch (command)
            {
                case ConnectTransport connect:
                    Connect(connect.Options);
                    break;
                case DisconnectTransport disconnect:
                    if (_connection is not null)
                    {
                        EndConnection(disconnect.Reason);
                    }

                    break;
                case TransportData data:
                    Write(data.Data);
                    break;
            }

            PullCommandsUnlessWriting();
        }

        private void Connect(TransportOptions options)
        {
            if (_connection is not null)
            {
                Emit(_stage._out, new TransportError(
                    new InvalidOperationException("A connection is already open or being opened."), Fatal: false));
                return;
            }

            if (Validate(options) is { } invalid)
            {
                Emit(_stage._out, new TransportError(invalid, Fatal: true));
                Emit(_stage._out, new TransportDisconnected(DisconnectReason.Error));
                return;
            }

            var connection = new Connection(options);
            _connection = connection;
            ScheduleOnce(ConnectTimeoutTimer, options.ConnectTimeout);
            ResolveAsync(options.Host, options.Port)
                .ContinueWith(t => _onResolved((connection, t)), TaskContinuationOptions.ExecuteSynchronously);
        }

        private void OnResolved(Connection connection, Task<IPEndPoint> resolved)
        {
            if (connection != _connection)
            {
                return;
            }

            if (resolved.Exception?.GetBaseException() is { } error)
            {
                // An unknown name will not resolve on the next try either; anything else (no network, DNS
                // server down) may.
                var fatal = error is SocketException { SocketErrorCode: SocketError.HostNotFound or SocketError.NoData };
                EndConnection(DisconnectReason.Error, new TransportError(error, fatal));
                return;
            }

            var toSocket = new SubSourceOutlet<ByteString>(this, "to-socket");
            toSocket.SetHandler(new LambdaOutHandler(
                onPull: () => WritePending(connection),
                onDownstreamFinish: _ => { })); // the end of the connection is reported by the socket sink

            var fromSocket = new SubSinkInlet<ByteString>(this, "from-socket");
            fromSocket.SetHandler(new LambdaInHandler(
                onPush: () => Emit(_stage._out, new TransportData(fromSocket.Grab())),
                onUpstreamFinish: () => OnSocketEnded(connection, null),
                onUpstreamFailure: ex => OnSocketEnded(connection, ex)));

            connection.ToSocket = toSocket;
            connection.FromSocket = fromSocket;

            var options = connection.Options;
            Source.FromGraph(toSocket.Source)
                .ViaMaterialized(_stage._connectionFlow(resolved.Result, options), Keep.Right)
                .To(fromSocket.Sink)
                .Run(SubFusingMaterializer)
                .ContinueWith(t => _onConnected((connection, t)), TaskContinuationOptions.ExecuteSynchronously);
        }

        private void OnConnected(Connection connection, Task<StreamTcp.OutgoingConnection> connected)
        {
            if (connection != _connection)
            {
                return;
            }

            if (!connected.IsCompletedSuccessfully)
            {
                OnSocketEnded(connection, connected.Exception?.GetBaseException());
                return;
            }

            CancelTimer(ConnectTimeoutTimer);
            connection.IsOpen = true;
            var info = new ConnectionInfo(connected.Result.LocalAddress, connected.Result.RemoteAddress);
            Emit(_stage._out, new TransportConnected(info));
        }

        /// <summary>The socket side ended without being asked to: peer close, reset, refusal or idle timeout.</summary>
        private void OnSocketEnded(Connection connection, Exception? error)
        {
            if (connection != _connection)
            {
                return;
            }

            if (error is TimeoutException)
            {
                EndConnection(DisconnectReason.Timeout);
                return;
            }

            var reason = connection.IsOpen ? DisconnectReason.Transient : DisconnectReason.Error;
            if (error is null && !connection.IsOpen)
            {
                error = new IOException("The connection closed before it was established.");
            }

            EndConnection(reason, error is null ? null : new TransportError(error, Fatal: false));
        }

        protected override void OnTimer(object timerKey)
        {
            if (_connection is { IsOpen: false })
            {
                EndConnection(DisconnectReason.Timeout);
            }
        }

        /// <summary>Closes the current connection and reports it, optionally after an error.</summary>
        private void EndConnection(DisconnectReason reason, TransportError? error = null)
        {
            _connection!.Close();
            _connection = null;
            CancelTimer(ConnectTimeoutTimer);

            if (error is not null)
            {
                Emit(_stage._out, error);
            }

            Emit(_stage._out, new TransportDisconnected(reason));
            PullCommandsUnlessWriting();
        }

        private void Write(ByteString bytes)
        {
            if (_connection is not { IsOpen: true } connection)
            {
                Emit(_stage._out, new TransportError(
                    new InvalidOperationException("No connection is open."), Fatal: false));
                return;
            }

            connection.PendingWrite = bytes;
            WritePending(connection);
        }

        private void WritePending(Connection connection)
        {
            if (connection.PendingWrite is not { } bytes || connection.ToSocket is not { IsAvailable: true } toSocket)
            {
                return;
            }

            connection.PendingWrite = null;
            toSocket.Push(bytes);
            PullCommandsUnlessWriting();
        }

        /// <summary>Reads from the socket only when downstream asked for an element.</summary>
        private void PullSocket()
        {
            if (_connection is { IsOpen: true, FromSocket: { IsClosed: false, HasBeenPulled: false } fromSocket })
            {
                fromSocket.Pull();
            }
        }

        /// <summary>Commands are read one at a time; a write that the socket has not taken yet holds the next one back.</summary>
        private void PullCommandsUnlessWriting()
        {
            if (_connection?.PendingWrite is null && !HasBeenPulled(_stage._in) && !IsClosed(_stage._in))
            {
                Pull(_stage._in);
            }
        }

        private static Exception? Validate(TransportOptions options) => options switch
        {
            not TcpTransportOptions => new ArgumentException(
                $"The TCP transport needs {nameof(TcpTransportOptions)}, got {options.GetType().Name}."),
            { Host: var host } when string.IsNullOrWhiteSpace(host) => new ArgumentException("Host is empty."),
            { Port: < 1 or > 65535 } => new ArgumentOutOfRangeException(nameof(options.Port), options.Port,
                "Port must be between 1 and 65535."),
            { ConnectTimeout: var t } when t <= TimeSpan.Zero => new ArgumentOutOfRangeException(
                nameof(options.ConnectTimeout), t, "ConnectTimeout must be positive."),
            { IdleTimeout: { } t } when t <= TimeSpan.Zero => new ArgumentOutOfRangeException(
                nameof(options.IdleTimeout), t, "IdleTimeout must be positive."),
            _ => null
        };

        /// <summary>Resolves the host, preferring IPv4 so <c>localhost</c> reaches servers bound to 127.0.0.1.</summary>
        private static async Task<IPEndPoint> ResolveAsync(string host, int port)
        {
            if (IPAddress.TryParse(host, out var ip))
            {
                return new IPEndPoint(ip, port);
            }

            var addresses = await System.Net.Dns.GetHostAddressesAsync(host).ConfigureAwait(false);
            var address = addresses.FirstOrDefault(a => a.AddressFamily == AddressFamily.InterNetwork)
                          ?? addresses.FirstOrDefault()
                          ?? throw new SocketException((int)SocketError.HostNotFound);
            return new IPEndPoint(address, port);
        }

        /// <summary>One connection attempt and, once it succeeded, the open connection.</summary>
        private sealed class Connection(TransportOptions options)
        {
            public readonly TransportOptions Options = options;
            public SubSourceOutlet<ByteString>? ToSocket;
            public SubSinkInlet<ByteString>? FromSocket;
            public ByteString? PendingWrite;

            /// <summary><c>true</c> once <see cref="TransportConnected"/> was emitted.</summary>
            public bool IsOpen;

            public void Close()
            {
                PendingWrite = null;
                if (ToSocket is { IsClosed: false })
                {
                    ToSocket.Complete();
                }

                if (FromSocket is { IsClosed: false })
                {
                    FromSocket.Cancel();
                }
            }
        }
    }
}
