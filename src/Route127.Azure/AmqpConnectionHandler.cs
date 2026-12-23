using System.IO.Pipelines;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Connections.Features;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.Logging;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol;

namespace Route127.Azure;

/// <summary>Runs the AMQP connections of one server.</summary>
internal sealed class AmqpConnectionHandler
{
    private readonly AmqpConnectionHost _engine;
    private int _connections;

    /// <summary>The version of this library, which clients also see.</summary>
    public static string Version { get; } = typeof(AmqpConnectionHandler).Assembly.GetName().Version?.ToString(3) ?? "0.0.0";

    /// <summary>Creates the AMQP engine and connects it to a broker.</summary>
    /// <param name="broker">Holds the entities that clients can use.</param>
    /// <param name="memory">The memory budget of the broker.</param>
    /// <param name="connectionClock">The connection clock. Never the broker clock.</param>
    /// <param name="loggerFactory">Creates the loggers.</param>
    /// <param name="metrics">Counts the messages.</param>
    public AmqpConnectionHandler(
        IBroker broker, MemoryBudget memory, TimeProvider connectionClock, ILoggerFactory loggerFactory, MessageMetrics metrics)
    {
        Resolver = new ServiceBusLinkResolver(broker, memory, connectionClock, loggerFactory, metrics);
        _engine = new AmqpConnectionHost(
            new AmqpServerIdentity("Route127.Azure", Version), Resolver, new EngineMemory(memory, connectionClock), connectionClock,
            loggerFactory.CreateLogger<AmqpConnectionHost>());
    }

    /// <summary>Connects the links to the broker.</summary>
    internal ServiceBusLinkResolver Resolver { get; }

    /// <summary>The number of connections that have not ended.</summary>
    public int ConnectionCount => Volatile.Read(ref _connections);

    /// <summary>The number of open AMQP sessions.</summary>
    public int SessionCount => _engine.SessionCount;

    /// <summary>Returns the number of open links in one direction.</summary>
    public int GetLinkCount(LinkDirection direction) => _engine.GetLinkCount(direction);

    /// <summary>Runs one TCP connection. Kestrel closes it when the task ends.</summary>
    public Task RunAsync(ConnectionContext connection)
    {
        // Kestrel requests this when the server stops. The engine then tells the client why the connection closes.
        var closeRequested = connection.Features.Get<IConnectionLifetimeNotificationFeature>()?.ConnectionClosedRequested ?? CancellationToken.None;
        var isTls = connection.Features.Get<ITlsConnectionFeature>() is not null;
        var info = new ConnectionInfo(connection.ConnectionId, connection.RemoteEndPoint?.ToString(), isTls, IsWebSocket: false);
        return RunAsync(connection.Transport, info, closeRequested);
    }

    /// <summary>Runs one connection over any transport, which the caller closes when the task ends.</summary>
    public async Task RunAsync(IDuplexPipe transport, ConnectionInfo info, CancellationToken closeRequested)
    {
        Interlocked.Increment(ref _connections);
        try
        {
            await _engine.RunAsync(transport, info, closeRequested).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Decrement(ref _connections);
            Resolver.OnConnectionEnded(info);
        }
    }
}
