using Akka;
using Akka.Streams.Dsl;

namespace Servus.Akka.Transport;

/// <summary>
/// Creates transport flows. A transport flow takes <see cref="ITransportOutbound"/> commands
/// (connect, disconnect, data) and emits <see cref="ITransportInbound"/> events
/// (connected, disconnected, error, reconnecting, data), so the connection lifecycle travels in the stream.
/// </summary>
public interface ITransportFactory
{
    /// <summary>
    /// Creates a new transport flow. Nothing is opened until a <see cref="ConnectTransport"/> is sent into it.
    /// </summary>
    Flow<ITransportOutbound, ITransportInbound, NotUsed> Create();
}
