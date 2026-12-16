using System.Net;

namespace Servus.Akka.Transport;

/// <summary>The endpoints of an open connection.</summary>
/// <param name="Local">The local endpoint.</param>
/// <param name="Remote">The remote endpoint.</param>
public sealed record ConnectionInfo(EndPoint Local, EndPoint Remote);
