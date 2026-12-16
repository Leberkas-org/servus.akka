using System.Collections.Concurrent;
using System.Net;
using System.Threading.Channels;
using Akka;
using Akka.IO;
using Akka.Streams;
using Akka.Streams.Dsl;
using Akka.Streams.Stage;

using Servus.Akka.Transport;

namespace Servus.Akka.Tests.Transport;

/// <summary>
/// An in-memory transport for tests of code built on top of a transport. It follows the same message contract as
/// the TCP transport, but its peer is a script written by the test: accept or refuse the next connect, push inbound
/// data and drop the connection. Every message sent into the flow shows up in <see cref="Outbound"/>.
/// </summary>
/// <remarks>
/// Script steps run in the order they were added, each one as soon as it applies: <see cref="AcceptNextConnect"/>
/// and <see cref="RefuseNextConnect"/> wait for a <see cref="ConnectTransport"/>, <see cref="Push"/> and
/// <see cref="Drop"/> wait for an open connection. Steps may be added before or after the flow is materialized;
/// they drive the most recently materialized flow.
/// </remarks>
public sealed class FakeTransport : ITransportFactory
{
    private readonly ConcurrentQueue<Step> _script = new();
    private readonly Channel<ITransportOutbound> _outbound = Channel.CreateUnbounded<ITransportOutbound>();
    private volatile Action? _runScript;

    /// <summary>Every message the flow received from above, in order: connects, disconnects and data.</summary>
    public ChannelReader<ITransportOutbound> Outbound => _outbound.Reader;

    /// <summary>Opens the next requested connection. Without <paramref name="info"/> a loopback-to-host info is reported.</summary>
    public void AcceptNextConnect(ConnectionInfo? info = null) => Add(new Accept(info));

    /// <summary>Fails the next requested connection with <paramref name="error"/>, followed by a disconnect with reason error.</summary>
    public void RefuseNextConnect(Exception error, bool fatal = false) => Add(new Refuse(error, fatal));

    /// <summary>Delivers bytes from the peer on the open connection.</summary>
    public void Push(ByteString data) => Add(new PushData(data));

    /// <summary>Ends the open connection from the peer side with the given reason.</summary>
    public void Drop(DisconnectReason reason) => Add(new DropConnection(reason));

    /// <inheritdoc />
    public Flow<ITransportOutbound, ITransportInbound, NotUsed> Create() => Flow.FromGraph(new Stage(this));

    private void Add(Step step)
    {
        _script.Enqueue(step);
        _runScript?.Invoke();
    }

    private abstract record Step;

    private sealed record Accept(ConnectionInfo? Info) : Step;

    private sealed record Refuse(Exception Error, bool Fatal) : Step;

    private sealed record PushData(ByteString Data) : Step;

    private sealed record DropConnection(DisconnectReason Reason) : Step;

    private sealed class Stage(FakeTransport transport) : GraphStage<FlowShape<ITransportOutbound, ITransportInbound>>
    {
        private readonly Inlet<ITransportOutbound> _in = new("fake-transport.in");
        private readonly Outlet<ITransportInbound> _out = new("fake-transport.out");

        public override FlowShape<ITransportOutbound, ITransportInbound> Shape => new(_in, _out);

        protected override GraphStageLogic CreateLogic(Attributes inheritedAttributes) => new Logic(this, transport);

        private sealed class Logic : GraphStageLogic
        {
            private readonly Stage _stage;
            private readonly FakeTransport _transport;
            private TransportOptions? _pendingConnect;
            private bool _connected;

            public Logic(Stage stage, FakeTransport transport) : base(stage.Shape)
            {
                _stage = stage;
                _transport = transport;
                SetHandler(stage._in, onPush: () =>
                {
                    var command = Grab(stage._in);
                    transport._outbound.Writer.TryWrite(command);
                    OnCommand(command);
                    RunScript();
                    Pull(stage._in);
                });
                SetHandler(stage._out, onPull: DoNothing);
            }

            public override void PreStart()
            {
                // Register first, then run: a step added in between is picked up by one of the two.
                _transport._runScript = GetAsyncCallback(RunScript);
                RunScript();
                Pull(_stage._in);
            }

            private void OnCommand(ITransportOutbound command)
            {
                switch (command)
                {
                    case ConnectTransport when _connected || _pendingConnect is not null:
                        Emit(_stage._out, new TransportError(
                            new InvalidOperationException("A connection is already open or being opened."), Fatal: false));
                        break;
                    case ConnectTransport connect:
                        _pendingConnect = connect.Options;
                        break;
                    case DisconnectTransport disconnect when _connected || _pendingConnect is not null:
                        _connected = false;
                        _pendingConnect = null;
                        Emit(_stage._out, new TransportDisconnected(disconnect.Reason));
                        break;
                    case TransportData when !_connected:
                        Emit(_stage._out, new TransportError(
                            new InvalidOperationException("No connection is open."), Fatal: false));
                        break;
                }
            }

            private void RunScript()
            {
                while (_transport._script.TryPeek(out var step) && TryRun(step))
                {
                    _transport._script.TryDequeue(out _);
                }
            }

            private bool TryRun(Step step)
            {
                switch (step)
                {
                    case Accept accept when _pendingConnect is { } options:
                        _pendingConnect = null;
                        _connected = true;
                        var info = accept.Info ?? new ConnectionInfo(
                            new IPEndPoint(IPAddress.Loopback, 0), new DnsEndPoint(options.Host, options.Port));
                        Emit(_stage._out, new TransportConnected(info));
                        return true;
                    case Refuse refuse when _pendingConnect is not null:
                        _pendingConnect = null;
                        Emit(_stage._out, new TransportError(refuse.Error, refuse.Fatal));
                        Emit(_stage._out, new TransportDisconnected(DisconnectReason.Error));
                        return true;
                    case PushData push when _connected:
                        Emit(_stage._out, new TransportData(push.Data));
                        return true;
                    case DropConnection drop when _connected:
                        _connected = false;
                        Emit(_stage._out, new TransportDisconnected(drop.Reason));
                        return true;
                    default:
                        return false;
                }
            }
        }
    }
}
