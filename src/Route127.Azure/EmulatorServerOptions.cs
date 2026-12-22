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

    /// <summary>
    /// The most connections that each listener keeps open. It closes further connections at once. The default is the
    /// Azure Service Bus quota for concurrent AMQP connections to a namespace:
    /// https://learn.microsoft.com/azure/service-bus-messaging/service-bus-quotas
    /// </summary>
    public int MaxConnectionsPerListener { get; init; } = 5_000;

    /// <summary>
    /// The path of a <c>Config.json</c> for Microsoft's emulator, which is read once. Without a path and without
    /// <see cref="ConfigJson"/>, the server starts without entities.
    /// </summary>
    public string? ConfigPath { get; init; }

    /// <summary>The text of a <c>Config.json</c>, instead of <see cref="ConfigPath"/>.</summary>
    public string? ConfigJson { get; init; }

    /// <summary>Receives all log output. The caller keeps ownership. Without it, the server logs nothing.</summary>
    public ILoggerFactory? LoggerFactory { get; init; }
}
