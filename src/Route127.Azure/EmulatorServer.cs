using System.Net;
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

namespace Route127.Azure;

/// <summary>One running emulator: an AMQP listener and an HTTP listener. Several can run in one process.</summary>
internal sealed partial class EmulatorServer : IAsyncDisposable
{
    private readonly WebApplication _app;
    private readonly Lock _stopLock = new();
    private Task? _stopTask;

    private EmulatorServer(WebApplication app, ReadinessState readiness, int amqpPort, int httpPort)
    {
        _app = app;
        Readiness = readiness;
        AmqpPort = amqpPort;
        HttpPort = httpPort;
    }

    /// <summary>The AMQP port in use, also when the operating system chose it.</summary>
    public int AmqpPort { get; }

    /// <summary>The HTTP port in use, also when the operating system chose it.</summary>
    public int HttpPort { get; }

    public ReadinessState Readiness { get; }

    /// <summary>The services of the host, for tests.</summary>
    internal IServiceProvider Services => _app.Services;

    /// <summary>Starts a server and returns it when it is ready. Throws, and releases both ports, when it cannot start.</summary>
    public static async Task<EmulatorServer> StartAsync(EmulatorServerOptions options, CancellationToken cancellationToken = default)
    {
        var server = await StartListenersAsync(options, cancellationToken).ConfigureAwait(false);
        server.Readiness.SetReady();
        return server;
    }

    /// <summary>Starts the listeners only. <c>/health</c> reports 503 until <see cref="Readiness"/> is set to ready.</summary>
    internal static async Task<EmulatorServer> StartListenersAsync(EmulatorServerOptions options, CancellationToken cancellationToken = default)
    {
        var loggerFactory = options.LoggerFactory ?? NullLoggerFactory.Instance;
        var readiness = new ReadinessState();
        ListenOptions? amqpListener = null;
        ListenOptions? httpListener = null;

        // The empty builder reads no configuration files or environment variables and adds no log providers.
        var builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions());

        builder.WebHost.UseKestrelCore().ConfigureKestrel(kestrel =>
        {
            kestrel.AddServerHeader = false;
            // Kestrel applies this to each listener separately. Its default is no limit.
            kestrel.Limits.MaxConcurrentConnections = options.MaxConnectionsPerListener;

            Listen(kestrel, options.ListenAddress, options.AmqpPort, listener =>
            {
                amqpListener = listener;
                listener.UseConnectionHandler<AmqpConnectionHandler>();
            });

            Listen(kestrel, options.ListenAddress, options.HttpPort, listener =>
            {
                httpListener = listener;
                listener.Protocols = HttpProtocols.Http1;
            });
        });

        builder.Services.AddRoutingCore();
        // Registered as an instance, so disposing the host does not dispose the caller's factory.
        builder.Services.Replace(ServiceDescriptor.Singleton(loggerFactory));
        builder.Services.Replace(ServiceDescriptor.Singleton<IHostLifetime, EmbeddedHostLifetime>());
        // The caller of StopAsync sets the time limit.
        builder.Services.Configure<HostOptions>(host => host.ShutdownTimeout = Timeout.InfiniteTimeSpan);

        var app = builder.Build();

        try
        {
            app.MapGet(HealthEndpoint.Path, (RequestDelegate)(context => HealthEndpoint.WriteAsync(context, readiness)));

            await app.StartAsync(cancellationToken).ConfigureAwait(false);

            // Kestrel replaces the requested endpoint with the bound one.
            var amqpPort = amqpListener!.IPEndPoint!.Port;
            var httpPort = httpListener!.IPEndPoint!.Port;

            LogListening(loggerFactory.CreateLogger<EmulatorServer>(), amqpPort, httpPort);
            return new EmulatorServer(app, readiness, amqpPort, httpPort);
        }
        catch
        {
            await app.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Reports 503, stops the listeners and closes all connections. Connections get half of <paramref name="limit"/> to
    /// finish and are then aborted, so that aborting them also fits in the limit. Later calls return the first call's
    /// task and ignore their own limit.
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

        try
        {
            using var graceful = new CancellationTokenSource(limit / 2);
            await _app.StopAsync(graceful.Token).ConfigureAwait(false);
        }
        finally
        {
            await _app.DisposeAsync().ConfigureAwait(false);
        }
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

    [LoggerMessage(EventId = 2, Level = LogLevel.Information, Message = "Listening for AMQP on port {AmqpPort} and HTTP on port {HttpPort}.")]
    private static partial void LogListening(ILogger logger, int amqpPort, int httpPort);
}
