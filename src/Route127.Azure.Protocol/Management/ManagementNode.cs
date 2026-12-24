using Microsoft.Extensions.Logging;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;
using Route127.Azure.Protocol.RequestResponse;
using Route127.Azure.Protocol.Transactions;

namespace Route127.Azure.Protocol.Management;

/// <summary>Accepts the links to the management address of every entity, <c>&lt;entity&gt;/$management</c>.</summary>
/// <remarks>
/// It ignores the link properties, such as <c>com.microsoft:entity-type</c>, because the address says everything.
/// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-amqp-request-response
/// </remarks>
internal sealed class ManagementNode : ILinkNode
{
    /// <summary>
    /// The largest request in bytes, unless the entity accepts messages above <see cref="MessageDecoder.MaxBlockSize"/>. Our own choice:
    /// twice that size, so a request that carries a message or the state of a session has room for the rest.
    /// </summary>
    internal const uint MaxRequestSize = LinkAttachResult.LargestMaxBlockSize;

    /// <summary>What the address of the node adds to the path of its entity.</summary>
    internal const string Suffix = "/$management";

    private readonly IBroker _broker;
    private readonly TimeProvider _connectionClock;
    private readonly MessageMetrics? _metrics;
    private readonly RequestResponseNode _requests;

    /// <summary>Creates the node for the entities of one broker.</summary>
    /// <param name="broker">Holds the entities.</param>
    /// <param name="sessionLinks">Finds the links that have locked a session of these entities.</param>
    /// <param name="transferGroups">Finds the AMQP sessions with transactions across entities.</param>
    /// <param name="waitingResponses">Counts the responses that wait.</param>
    /// <param name="connectionClock">The clock for the times in errors. Never the broker clock.</param>
    /// <param name="logger">Gets the refused requests.</param>
    /// <param name="metrics">Counts the messages of requests, or null.</param>
    public ManagementNode(
        IBroker broker, ISessionLinkFinder sessionLinks, TransferGroups transferGroups, WaitingResponses waitingResponses,
        TimeProvider connectionClock, ILogger logger, MessageMetrics? metrics = null)
    {
        _broker = broker;
        _connectionClock = connectionClock;
        _metrics = metrics;
        var operations = ManagementOperations.CreateAll(broker.Namespace, sessionLinks);
        var handler = new ManagementRequestHandler(broker, transferGroups, connectionClock, logger, operations, metrics);
        _requests = new RequestResponseNode(
            handler, new RequestResponseOptions("statusCode", "statusDescription", MaxRequestSize), waitingResponses, connectionClock, logger);
    }

    /// <inheritdoc/>
    public bool TryAttach(AttachContext context, CancellationToken ct, out ValueTask<LinkAttachResult> result)
    {
        // The address of a transaction coordinator is null.
        var path = context.Address is { } address ? LinkAddress.GetPath(address) : "";
        if (!path.EndsWith(Suffix, StringComparison.OrdinalIgnoreCase))
        {
            result = default;
            return false;
        }

        result = new(Attach(context, path[..^Suffix.Length]));
        return true;
    }

    /// <summary>Returns the largest request to an entity: enough to schedule one message of the largest size.</summary>
    private static long GetMaxRequestSize(IMessageEntity entity)
    {
        var limit = entity.GetSendLimit();

        return limit.IsSuccess && limit.Value > MessageDecoder.MaxBlockSize
            ? Math.Min(limit.Value + MessageDecoder.MaxBlockSize, int.MaxValue)
            : MaxRequestSize;
    }

    private LinkAttachResult Attach(AttachContext context, string entityPath)
    {
        if (_broker.TryGetEntity(entityPath, out var entity))
        {
            return _requests.Attach(context, entity.Path, _metrics?.Find(entity.Path), GetMaxRequestSize(entity));
        }

        var error = ErrorMapper.Map(
            new BrokerError(BrokerErrorCode.EntityNotFound),
            new ErrorContext { Host = context.HostName, EntityPath = entityPath },
            _connectionClock.GetUtcNow());
        return new LinkAttachResult { Refusal = error.Error };
    }
}
