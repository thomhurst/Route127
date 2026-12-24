using System.Net;
using Microsoft.Extensions.Logging;
using Route127.Azure.Admin;
using Route127.Azure.Tls;

namespace Route127.Azure;

/// <summary>Settings for one <see cref="EmulatorServer"/>.</summary>
internal sealed record EmulatorServerOptions
{
    /// <summary>
    /// The address that all listeners use. <see cref="IPAddress.IPv6Any"/> means every interface, over IPv4 and, where
    /// the system supports it, IPv6.
    /// </summary>
    public IPAddress ListenAddress { get; init; } = IPAddress.Loopback;

    /// <summary>The port for AMQP, which also serves HTTP. 0 lets the operating system choose a free port.</summary>
    public int AmqpPort { get; init; }

    /// <summary>The port for HTTP only. 0 lets the operating system choose a free port.</summary>
    public int HttpPort { get; init; }

    /// <summary>The port for AMQP and HTTP over TLS, when <see cref="Tls"/> turns it on. 0 lets the operating system choose a free port.</summary>
    public int TlsPort { get; init; }

    /// <summary>The certificate for a listener with TLS. Without it, or when its options name no certificate, there is no such listener.</summary>
    public TlsOptions? Tls { get; init; }

    /// <summary>
    /// The most connections that each listener keeps open. It closes further connections at once. The default is the
    /// Azure Service Bus quota for concurrent AMQP connections to a namespace:
    /// https://learn.microsoft.com/azure/service-bus-messaging/service-bus-quotas
    /// </summary>
    public int MaxConnectionsPerListener { get; init; } = 5_000;

    /// <summary>
    /// The most AMQP connections over WebSockets, on all listeners together. Further ones are refused with status 503. They do
    /// not count for <see cref="MaxConnectionsPerListener"/>.
    /// </summary>
    public int MaxWebSocketConnections { get; init; } = 5_000;

    /// <summary>
    /// The most connections with TLS, also counting those that became WebSockets. It closes further connections at once. Null means
    /// as many as fit in memory beside a full .NET heap, and at most <see cref="MaxConnectionsPerListener"/>.
    /// </summary>
    public int? MaxTlsConnections { get; init; }

    /// <summary>
    /// The broker clock, for everything that happens to messages and entities, such as locks and expiry. A test can control it.
    /// </summary>
    public TimeProvider BrokerTime { get; init; } = TimeProvider.System;

    /// <summary>The connection clock, for time limits on connections. Never the broker clock.</summary>
    public TimeProvider ConnectionTime { get; init; } = TimeProvider.System;

    /// <summary>
    /// How long a new connection can take to show its protocol. An option only so that a test on a busy machine can use a longer one.
    /// </summary>
    public TimeSpan ProtocolDetectionLimit { get; init; } = ProtocolDetection.DefaultTimeLimit;

    /// <summary>
    /// How long the TLS handshake of a new connection can take, on the real clock because Kestrel measures it. The wait for the
    /// protocol starts after it. An option only so that a test on a busy machine can use a longer one.
    /// </summary>
    public TimeSpan TlsHandshakeLimit { get; init; } = TlsListener.DefaultHandshakeLimit;

    /// <summary>
    /// The path of a <c>Config.json</c> for Microsoft's emulator, which is read once. Without a path and without
    /// <see cref="ConfigJson"/>, the server starts without entities.
    /// </summary>
    public string? ConfigPath { get; init; }

    /// <summary>The text of a <c>Config.json</c>, instead of <see cref="ConfigPath"/>.</summary>
    public string? ConfigJson { get; init; }

    /// <summary>Entities to create after those of the configuration.</summary>
    public CodeEntities Entities { get; init; } = CodeEntities.None;

    /// <summary>
    /// The memory that messages and other data of clients may use. At the limit, the server refuses to store more until clients
    /// have received enough. Null means 40% of the memory that is available to the heap of the process.
    /// </summary>
    public long? MemoryBudgetInBytes { get; init; }

    /// <summary>
    /// Whether the server gives memory back to the operating system after a load peak. That takes a collection that stops the
    /// whole process, so it is off by default: the process can belong to an application.
    /// </summary>
    public bool TrimMemory { get; init; }

    /// <summary>Receives all log output. The caller keeps ownership. Without it, the server logs nothing.</summary>
    public ILoggerFactory? LoggerFactory { get; init; }

    /// <summary>
    /// Receives where the configuration asks for the log, before the server logs anything. The library does not act on it,
    /// because logging belongs to the caller. Not called without a configuration, or when it has no usable namespace.
    /// </summary>
    public Action<ConfigFileLogging>? LoggingConfigured { get; init; }
}
