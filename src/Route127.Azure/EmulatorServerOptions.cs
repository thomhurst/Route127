using System.Net;
using Microsoft.Extensions.Logging;

namespace Route127.Azure;

/// <summary>Settings for one <see cref="EmulatorServer"/>.</summary>
internal sealed class EmulatorServerOptions
{
    /// <summary>
    /// The address that both listeners use. <see cref="IPAddress.IPv6Any"/> means every interface, over IPv4 and, where
    /// the system supports it, IPv6.
    /// </summary>
    public IPAddress ListenAddress { get; init; } = IPAddress.Loopback;

    /// <summary>The AMQP port. 0 lets the operating system choose a free port.</summary>
    public int AmqpPort { get; init; }

    /// <summary>The HTTP port. 0 lets the operating system choose a free port.</summary>
    public int HttpPort { get; init; }

    /// <summary>Receives all log output. The caller keeps ownership. Without it, the server logs nothing.</summary>
    public ILoggerFactory? LoggerFactory { get; init; }
}
