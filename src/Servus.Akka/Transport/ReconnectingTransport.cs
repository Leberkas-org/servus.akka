using Akka;
using Akka.Streams;
using Akka.Streams.Dsl;
using Akka.Streams.Stage;

namespace Servus.Akka.Transport;

/// <summary>
/// Adds automatic reconnection to any <see cref="ITransportFactory"/>. After an unplanned disconnect (any reason
/// other than <see cref="DisconnectReason.Graceful"/>) the wrapper sends the last <see cref="ConnectTransport"/>
/// again, with backoff between attempts (see <see cref="ReconnectOptions.DelayBefore"/>), and announces each attempt with a
/// <see cref="TransportReconnecting"/>. It does not reconnect after a disconnect requested from above or after a
/// fatal <see cref="TransportError"/>. Data sent while disconnected is held and replayed, or dropped, per
/// <see cref="ReconnectOptions.BufferPolicy"/>.
/// </summary>
public static class ReconnectingTransport
{
    /// <summary>Wraps <paramref name="inner"/> so every flow it creates reconnects on its own.</summary>
    /// <exception cref="ArgumentOutOfRangeException">An option is out of range.</exception>
    public static ITransportFactory Wrap(ITransportFactory inner, ReconnectOptions? options = null)
    {
        options ??= new ReconnectOptions();
        options.Validate();
        return new Factory(inner, options);
    }

    private sealed class Factory(ITransportFactory inner, ReconnectOptions options) : ITransportFactory
    {
        public Flow<ITransportOutbound, ITransportInbound, NotUsed> Create() =>
            BidiFlow.FromGraph(new ReconnectStage(options)).Join(inner.Create());
    }
}

/// <summary>
/// Sits between the code above and the inner transport:
/// <c>fromAbove → toInner</c> carries commands down, <c>fromInner → toAbove</c> carries events up.
/// All emissions use <see cref="GraphStageLogic.Emit{T}(Outlet{T},T)"/>, which queues behind earlier ones and
/// respects back-pressure, so the order of messages is always the order they were produced in.
/// </summary>
internal sealed class ReconnectStage(ReconnectOptions options)
    : GraphStage<BidiShape<ITransportOutbound, ITransportOutbound, ITransportInbound, ITransportInbound>>
{
    private readonly Inlet<ITransportOutbound> _fromAbove = new("reconnect.from-above");
    private readonly Outlet<ITransportOutbound> _toInner = new("reconnect.to-inner");
    private readonly Inlet<ITransportInbound> _fromInner = new("reconnect.from-inner");
    private readonly Outlet<ITransportInbound> _toAbove = new("reconnect.to-above");

    public override BidiShape<ITransportOutbound, ITransportOutbound, ITransportInbound, ITransportInbound> Shape =>
        new(_fromAbove, _toInner, _fromInner, _toAbove);

    protected override GraphStageLogic CreateLogic(Attributes inheritedAttributes) => new Logic(this, options);

    private sealed class Logic : TimerGraphStageLogic
    {
        private const string RetryTimer = "reconnect";

        private readonly ReconnectStage _stage;
        private readonly ReconnectOptions _options;
        private readonly Queue<TransportData> _held = new();

        /// <summary>The connect to keep alive; <c>null</c> when no connection is wanted.</summary>
        private ConnectTransport? _target;

        private bool _connected;
        private bool _fatal;
        private int _attempt;

        public Logic(ReconnectStage stage, ReconnectOptions options) : base(stage.Shape)
        {
            _stage = stage;
            _options = options;

            SetHandler(stage._fromAbove,
                onPush: () =>
                {
                    OnCommand(Grab(stage._fromAbove));
                    PullAbove();
                },
                onUpstreamFinish: () =>
                {
                    _target = null;
                    CancelTimer(RetryTimer);
                    Complete(stage._toInner); // the inner transport closes its connection and completes
                });
            SetHandler(stage._toInner, onPull: PullAbove);

            SetHandler(stage._fromInner,
                onPush: () => OnEvent(Grab(stage._fromInner)),
                onUpstreamFinish: () =>
                {
                    CancelTimer(RetryTimer);
                    Complete(stage._toAbove);
                    Complete(stage._toInner);
                    Cancel(stage._fromAbove);
                });
            SetHandler(stage._toAbove, onPull: () =>
            {
                if (!HasBeenPulled(stage._fromInner) && !IsClosed(stage._fromInner))
                {
                    Pull(stage._fromInner);
                }
            });
        }

        private bool WaitingForConnection => _target is not null && !_connected;

        private void OnCommand(ITransportOutbound command)
        {
            switch (command)
            {
                case ConnectTransport connect:
                    _target = connect;
                    _fatal = false;
                    _attempt = 0;
                    CancelTimer(RetryTimer);
                    Emit(_stage._toInner, connect);
                    break;

                case DisconnectTransport disconnect:
                    _target = null;
                    CancelTimer(RetryTimer);
                    DiscardHeld("a disconnect was requested");
                    Emit(_stage._toInner, disconnect);
                    break;

                case TransportData data when WaitingForConnection:
                    Hold(data);
                    break;

                default:
                    Emit(_stage._toInner, command);
                    break;
            }
        }

        private void OnEvent(ITransportInbound message)
        {
            Emit(_stage._toAbove, message);
            switch (message)
            {
                case TransportConnected:
                    _connected = true;
                    _attempt = 0;
                    Replay();
                    break;

                case TransportError { Fatal: true }:
                    _fatal = true;
                    break;

                case TransportDisconnected disconnected:
                    _connected = false;
                    OnDisconnected(disconnected.Reason);
                    break;
            }
        }

        private void OnDisconnected(DisconnectReason reason)
        {
            if (_target is null)
            {
                return; // requested from above, or already given up
            }

            if (reason == DisconnectReason.Graceful || _fatal)
            {
                _target = null;
                DiscardHeld(_fatal ? "the transport reported a fatal error" : "the connection was closed gracefully");
                return;
            }

            _attempt++;
            if (_attempt > _options.MaxAttempts)
            {
                var discarded = _held.Count;
                _held.Clear();
                _target = null;
                Emit(_stage._toAbove, new TransportError(
                    new ReconnectFailedException(_attempt - 1, discarded), Fatal: true));
                return;
            }

            var delay = _options.DelayBefore(_attempt);
            Emit(_stage._toAbove, new TransportReconnecting(_attempt, delay));
            if (delay == TimeSpan.Zero)
            {
                Emit(_stage._toInner, _target);
            }
            else
            {
                ScheduleOnce(RetryTimer, delay);
            }

            PullAbove(); // keep accepting data so it can be held
        }

        protected override void OnTimer(object timerKey)
        {
            if (_target is not null)
            {
                Emit(_stage._toInner, _target);
            }
        }

        private void Hold(TransportData data)
        {
            if (_options.BufferPolicy == ReconnectBufferPolicy.Drop)
            {
                ReportDiscarded(1, "not connected and the buffer policy is Drop");
            }
            else if (_held.Count >= _options.BufferSize)
            {
                ReportDiscarded(1, $"the reconnect buffer is full ({_options.BufferSize} messages)");
            }
            else
            {
                _held.Enqueue(data);
            }
        }

        private void Replay()
        {
            if (_held.Count > 0)
            {
                EmitMultiple(_stage._toInner, _held.ToList());
                _held.Clear();
            }
        }

        private void DiscardHeld(string reason)
        {
            if (_held.Count > 0)
            {
                ReportDiscarded(_held.Count, reason);
                _held.Clear();
            }
        }

        private void ReportDiscarded(int count, string reason) =>
            Emit(_stage._toAbove, new TransportError(new TransportDataDiscardedException(count, reason), Fatal: false));

        /// <summary>
        /// Commands are read when the inner transport wants one, and also while waiting for a connection, so data
        /// sent in the meantime can be held instead of piling up above.
        /// </summary>
        private void PullAbove()
        {
            if (!HasBeenPulled(_stage._fromAbove) && !IsClosed(_stage._fromAbove)
                && (IsAvailable(_stage._toInner) || WaitingForConnection))
            {
                Pull(_stage._fromAbove);
            }
        }
    }
}
