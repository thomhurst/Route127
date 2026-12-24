using System.Net;
using System.Runtime;
using System.Security.Cryptography;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Route127.Azure.Admin;
using Route127.Azure.Broker;
using Route127.Azure.Tls;
using Route127.Logging;

namespace Route127.Azure;

/// <summary>
/// One running emulator: a listener for AMQP and HTTP, one for HTTP only, and optionally one for AMQP and HTTP over TLS. All
/// accept AMQP over WebSockets. Several can run in one process.
/// </summary>
internal sealed partial class EmulatorServer : IAsyncDisposable
{
    private readonly WebApplication _app;
    private readonly ServerCertificate? _certificate;
    private readonly Broker.Broker _broker;
    private readonly ILogger _logger;
    private readonly Lock _stopLock = new();
    private Task? _stopTask;

    private EmulatorServer(
        WebApplication app, AmqpConnectionHandler amqp, ServerMetrics metrics, ConfiguredBroker configured, MemoryTrimmer? trimmer,
        ReadinessState readiness, ServerCertificate? certificate, ILogger logger, int amqpPort, int httpPort, int? tlsPort)
    {
        _app = app;
        _certificate = certificate;
        Amqp = amqp;
        Metrics = metrics;
        _logger = logger;
        _broker = configured.Broker;
        Trimmer = trimmer;
        NamespaceName = configured.NamespaceName;
        Readiness = readiness;
        AmqpPort = amqpPort;
        HttpPort = httpPort;
        TlsPort = tlsPort;
    }

    /// <summary>The port in use for AMQP and HTTP, also when the operating system chose it.</summary>
    public int AmqpPort { get; }

    /// <summary>The port in use for HTTP only, also when the operating system chose it.</summary>
    public int HttpPort { get; }

    /// <summary>The port in use for AMQP and HTTP over TLS, also when the operating system chose it. Null when TLS is off.</summary>
    public int? TlsPort { get; }

    public ReadinessState Readiness { get; }

    /// <summary>Holds the entities. Those of the configuration exist before a listener opens.</summary>
    public IBroker Broker => _broker;

    /// <summary>The name of the namespace in the configuration.</summary>
    public string NamespaceName { get; }

    /// <summary>The services of the host, for tests.</summary>
    internal IServiceProvider Services => _app.Services;

    /// <summary>Gives memory back after a load peak, or null when that is off. Visible for tests.</summary>
    internal MemoryTrimmer? Trimmer { get; }

    /// <summary>Runs the AMQP connections. Visible for tests.</summary>
    internal AmqpConnectionHandler Amqp { get; }

    /// <summary>The meter of this server. Visible for tests.</summary>
    internal ServerMetrics Metrics { get; }

    /// <summary>
    /// Creates the entities of the configuration, starts a server and returns it when it is ready. Throws, and releases all
    /// ports, when it cannot start.
    /// </summary>
    /// <exception cref="TlsOptionsException">A TLS option cannot be used.</exception>
    /// <exception cref="Route127ConfigurationException">The configuration cannot be used.</exception>
    public static async Task<EmulatorServer> StartAsync(EmulatorServerOptions options, CancellationToken cancellationToken = default)
    {
        var server = await StartListenersAsync(options, cancellationToken).ConfigureAwait(false);
        server.Readiness.SetReady();
        return server;
    }

    /// <summary>Does everything but the last step of a start. <c>/health</c> reports 503 until <see cref="Readiness"/> is set to ready.</summary>
    internal static async Task<EmulatorServer> StartListenersAsync(EmulatorServerOptions options, CancellationToken cancellationToken = default)
    {
        ILoggerFactory loggerFactory = options.LoggerFactory is { } hostLoggers ? new SafeLoggerFactory(hostLoggers) : NullLoggerFactory.Instance;
        var metrics = new ServerMetrics();
        ConfiguredBroker? configured = null;
        ServerCertificate? certificate = null;
        try
        {
            // First, so that no client can connect before all entities exist.
            configured = await ConfigLoader.LoadAsync(options, loggerFactory, metrics.Messages, cancellationToken).ConfigureAwait(false);
            if (options.Tls is { } tls)
            {
                certificate = await ServerCertificateLoader.LoadAsync(
                    tls, configured.Clocks.Connection, loggerFactory.CreateLogger(typeof(ServerCertificateLoader)), cancellationToken).ConfigureAwait(false);
            }

            return await OpenListenersAsync(options, loggerFactory, metrics, configured, certificate, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            metrics.Dispose();
            certificate?.Dispose();
            configured?.Broker.Close();
            throw;
        }
    }

    /// <summary>The server that this returns owns the metrics and the certificate.</summary>
    private static async Task<EmulatorServer> OpenListenersAsync(
        EmulatorServerOptions options, ILoggerFactory loggerFactory, ServerMetrics metrics, ConfiguredBroker configured,
        ServerCertificate? certificate, CancellationToken cancellationToken)
    {
        // Before a client can use memory. Its timer does not run until much is released, so a failed start leaves nothing behind.
        var trimmer = options.TrimMemory ? new MemoryTrimmer(configured.Memory, configured.Clocks.Connection) : null;
        var amqp = new AmqpConnectionHandler(
            configured.Broker, configured.Memory, configured.Clocks.Connection, loggerFactory, metrics.Messages);
        metrics.AddGauges(configured.Broker, amqp);
        var webSockets = new WebSocketEndpoint(amqp, configured.Clocks.Connection, loggerFactory.CreateLogger<WebSocketEndpoint>());
        var readiness = new ReadinessState();
        var http = new HttpEndpoints(
            readiness,
            new ManagementEndpoint(
                new AdminHandler(configured.Broker.Namespace, configured.NamespaceName, configured.Clocks.Broker),
                configured.Clocks.Connection,
                loggerFactory.CreateLogger<ManagementEndpoint>()),
            // Not one from a file, because its owner can give it to the clients.
            options.Tls is { SelfSigned: true } ? certificate?.ExportPublicPem() : null);
        ListenOptions? amqpListener = null;
        ListenOptions? httpListener = null;
        ListenOptions? tlsListener = null;

        // The empty builder reads no configuration files or environment variables and adds no log providers.
        var builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions());

        builder.WebHost.UseKestrelCore().ConfigureKestrel(kestrel =>
        {
            kestrel.AddServerHeader = false;
            // Kestrel applies this to each listener separately. Its default is no limit.
            kestrel.Limits.MaxConcurrentConnections = options.MaxConnectionsPerListener;
            // Kestrel stops counting a connection there when it becomes a WebSocket. This limit is for all listeners together.
            kestrel.Limits.MaxConcurrentUpgradedConnections = options.MaxWebSocketConnections;

            Listen(kestrel, options.ListenAddress, options.AmqpPort, listener =>
            {
                amqpListener = listener;
                listener.Protocols = HttpProtocols.Http1;
                listener.UseRoute127ProtocolDetection(amqp.RunAsync, configured.Clocks.Connection, options.ProtocolDetectionLimit);
            });

            Listen(kestrel, options.ListenAddress, options.HttpPort, listener =>
            {
                httpListener = listener;
                listener.Protocols = HttpProtocols.Http1;
            });

            if (certificate is not null)
            {
                Listen(kestrel, options.ListenAddress, options.TlsPort, listener =>
                {
                    tlsListener = listener;
                    listener.Protocols = HttpProtocols.Http1;
                    // Before the handshake, which is when a connection starts to need memory.
                    new TlsConnectionLimit(
                        options.MaxTlsConnections ?? TlsConnectionLimit.GetDefault(options.MaxConnectionsPerListener),
                        configured.Clocks.Connection,
                        loggerFactory.CreateLogger<TlsConnectionLimit>()).Use(listener);
                    // Before the detection, which must see the decrypted bytes.
                    listener.UseRoute127Tls(certificate, options.TlsHandshakeLimit);
                    listener.UseRoute127ProtocolDetection(amqp.RunAsync, configured.Clocks.Connection, options.ProtocolDetectionLimit);
                });
            }
        });

        // Registered as an instance, so disposing the host does not dispose the caller's factory.
        builder.Services.Replace(ServiceDescriptor.Singleton(loggerFactory));
        builder.Services.Replace(ServiceDescriptor.Singleton<IHostLifetime, EmbeddedHostLifetime>());
        // The caller of StopAsync sets the time limit.
        builder.Services.Configure<HostOptions>(host => host.ShutdownTimeout = Timeout.InfiniteTimeSpan);

        var app = builder.Build();

        try
        {
            webSockets.Use(app);
            app.Run(http.HandleAsync);

            await app.StartAsync(cancellationToken).ConfigureAwait(false);

            // Kestrel replaces the requested endpoint with the bound one.
            var amqpPort = amqpListener!.IPEndPoint!.Port;
            var httpPort = httpListener!.IPEndPoint!.Port;

            var logger = loggerFactory.CreateLogger<EmulatorServer>();
            LogListening(logger, ServerVersion.Current.Version, ServerVersion.Current.Commit, amqpPort, httpPort, GCSettings.IsServerGC ? "server" : "workstation");
            var tlsPort = tlsListener?.IPEndPoint!.Port;
            if (tlsPort is { } port)
            {
                LogListeningWithTls(logger, port, certificate!.Certificate.GetCertHashString(HashAlgorithmName.SHA256));
            }

            return new EmulatorServer(app, amqp, metrics, configured, trimmer, readiness, certificate, logger, amqpPort, httpPort, tlsPort);
        }
        catch
        {
            await app.DisposeAsync().ConfigureAwait(false);
            trimmer?.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Reports 503, stops the listeners and closes all connections. Connections get half of <paramref name="limit"/> to
    /// finish and are then aborted, so that aborting them also fits in the limit. That logs a warning, unless
    /// <paramref name="limit"/> is zero. Later calls return the first call's task and ignore their own limit.
    /// </summary>
    public Task StopAsync(TimeSpan limit)
    {
        lock (_stopLock)
        {
            return _stopTask ??= StopCoreAsync(limit);
        }
    }

    /// <summary>Stops the server without waiting for connections to finish.</summary>
    public ValueTask DisposeAsync() => new(StopAsync(TimeSpan.Zero));

    private async Task StopCoreAsync(TimeSpan limit)
    {
        Readiness.SetStopping();
        LogStopping(_logger);

        try
        {
            using var graceful = new CancellationTokenSource(limit / 2);
            try
            {
                await _app.StopAsync(graceful.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (graceful.IsCancellationRequested)
            {
                // Reported below. The host does not always throw when the time is over.
            }

            if (graceful.IsCancellationRequested && limit > TimeSpan.Zero)
            {
                LogAborted(_logger, (limit / 2).TotalMilliseconds);
            }
        }
        finally
        {
            Metrics.Dispose();
            await _app.DisposeAsync().ConfigureAwait(false);
            Trimmer?.Dispose();
            _certificate?.Dispose();
            // After the connections, so that a client is told that the server stops and not that its queue is gone. The clock can
            // belong to a test that keeps it, and a timer that is still set would keep the broker in memory.
            _broker.Close();
        }

        LogStopped(_logger);
    }

    private static void Listen(KestrelServerOptions kestrel, IPAddress address, int port, Action<ListenOptions> configure)
    {
        if (address.Equals(IPAddress.IPv6Any))
        {
            // Unlike Listen, this falls back to IPv4 when the system has no IPv6.
            kestrel.ListenAnyIP(port, configure);
        }
        else
        {
            kestrel.Listen(address, port, configure);
        }
    }

    [LoggerMessage(EventId = 2, Level = LogLevel.Information, Message = "Route127.Azure {Version} (commit {Commit}) is listening for AMQP on port {AmqpPort} and HTTP on port {HttpPort}, with the {GarbageCollector} garbage collector.")]
    private static partial void LogListening(ILogger logger, string version, string commit, int amqpPort, int httpPort, string garbageCollector);

    [LoggerMessage(EventId = 12, Level = LogLevel.Information, Message = "Listening for AMQP and HTTP over TLS on port {TlsPort}. The SHA-256 fingerprint of the certificate is {Fingerprint}.")]
    private static partial void LogListeningWithTls(ILogger logger, int tlsPort, string fingerprint);

    [LoggerMessage(EventId = 7, Level = LogLevel.Warning, Message = "Some connections did not close within {Milliseconds} ms after the server was asked to stop, so they were aborted.")]
    private static partial void LogAborted(ILogger logger, double milliseconds);

    [LoggerMessage(EventId = 13, Level = LogLevel.Information, Message = "The server is stopping.")]
    private static partial void LogStopping(ILogger logger);

    [LoggerMessage(EventId = 14, Level = LogLevel.Information, Message = "The server has stopped.")]
    private static partial void LogStopped(ILogger logger);
}
