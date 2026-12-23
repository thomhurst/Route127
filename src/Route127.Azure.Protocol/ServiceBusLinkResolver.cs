using Microsoft.Extensions.Logging;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Cbs;
using Route127.Azure.Protocol.Management;
using Route127.Azure.Protocol.RequestResponse;
using Route127.Azure.Protocol.Sessions;
using Route127.Azure.Protocol.Transactions;

namespace Route127.Azure.Protocol;

/// <summary>Connects each link to the node that its address names.</summary>
public sealed class ServiceBusLinkResolver : ILinkEndpointResolver
{
    private readonly CbsNode _cbs;
    private readonly CoordinatorNode _coordinator;
    private readonly SessionLinks _sessionLinks = new();
    private readonly ILinkNode[] _nodes;

    /// <summary>Creates a resolver for the links of one server.</summary>
    /// <param name="broker">Holds the entities.</param>
    /// <param name="memory">Counts the responses that wait for a client, and large messages while they arrive. The budget of the broker.</param>
    /// <param name="connectionClock">The clock for the expiry of tokens and the times in errors. Never the broker clock.</param>
    /// <param name="loggerFactory">Creates the loggers. They never receive a token or the content of a message.</param>
    /// <param name="metrics">Counts the messages, or null.</param>
    public ServiceBusLinkResolver(
        IBroker broker, MemoryBudget memory, TimeProvider connectionClock, ILoggerFactory loggerFactory, MessageMetrics? metrics = null)
        : this(broker, memory, connectionClock, loggerFactory, [], metrics)
    {
    }

    /// <summary>Creates a resolver with further nodes, which are asked in their order and before the entities.</summary>
    internal ServiceBusLinkResolver(
        IBroker broker, MemoryBudget memory, TimeProvider connectionClock, ILoggerFactory loggerFactory, ReadOnlySpan<ILinkNode> furtherNodes,
        MessageMetrics? metrics = null)
    {
        ArgumentNullException.ThrowIfNull(broker);
        ArgumentNullException.ThrowIfNull(memory);
        ArgumentNullException.ThrowIfNull(connectionClock);
        ArgumentNullException.ThrowIfNull(loggerFactory);

        var waitingResponses = new WaitingResponses(memory);
        _cbs = new CbsNode(path => broker.TryGetEntity(path, out _), waitingResponses, connectionClock, loggerFactory.CreateLogger<CbsNode>());
        var transferGroups = new TransferGroups();
        _coordinator = new CoordinatorNode(
            broker.Transactions, transferGroups, connectionClock, loggerFactory.CreateLogger<CoordinatorNode>());
        _nodes =
        [
            _cbs,
            .. furtherNodes,

            new ManagementNode(
                broker, _sessionLinks, transferGroups, waitingResponses, connectionClock, loggerFactory.CreateLogger<ManagementNode>(), metrics),

            _coordinator,

            // The last one, because it answers every address.
            new EntityLinkResolver(
                broker, _sessionLinks, transferGroups, memory, connectionClock, loggerFactory.CreateLogger<EntityLinkResolver>(), metrics),
        ];
    }

    /// <summary>The number of connections that have sent a token and not ended, for tests.</summary>
    internal int ConnectionCount => _cbs.ConnectionCount;

    /// <summary>The number of open links to a session, not counting repeated names, for tests.</summary>
    internal int SessionLinkCount => _sessionLinks.Count;

    /// <inheritdoc/>
    public ValueTask<LinkAttachResult> AttachAsync(AttachContext context, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(context);

        foreach (var node in _nodes)
        {
            if (node.TryAttach(context, ct, out var result))
            {
                return result;
            }
        }

        throw new InvalidOperationException("The last node answers every address.");
    }

    /// <inheritdoc/>
    public void OnSettlementLost(ConnectionInfo connection, ReadOnlySpan<byte> transactionId)
    {
        ArgumentNullException.ThrowIfNull(connection);

        _coordinator.OnSettlementLost(connection, transactionId);
    }

    /// <summary>
    /// Releases what belongs to a connection and not to one of its links. The host calls it once, after
    /// <see cref="IAmqpConnectionHost.RunAsync"/> has completed.
    /// </summary>
    /// <param name="connection">The object that the host passed to the engine.</param>
    public void OnConnectionEnded(ConnectionInfo connection)
    {
        ArgumentNullException.ThrowIfNull(connection);

        _cbs.OnConnectionEnded(connection);
        _coordinator.OnConnectionEnded(connection);
    }
}
