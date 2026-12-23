using Microsoft.Extensions.Logging;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;
using Route127.Azure.Protocol.RequestResponse;

namespace Route127.Azure.Protocol.Management;

/// <summary>Accepts the links to the management address of every entity, <c>&lt;entity&gt;/$management</c>.</summary>
/// <remarks>
/// It ignores the link properties, such as <c>com.microsoft:entity-type</c>, because the address says everything.
/// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-amqp-request-response
/// </remarks>
internal sealed class ManagementNode : ILinkNode
{
    /// <summary>
    /// The largest request in bytes. Our own choice: twice the largest message that an entity can accept, so a request that
    /// carries a message or the state of a session has room for the rest.
    /// </summary>
    internal const uint MaxRequestSize = 2 * 1024 * 1024;

    private const string Suffix = "/$management";

    private readonly IBroker _broker;
    private readonly TimeProvider _connectionClock;
    private readonly RequestResponseNode _requests;

    /// <summary>Creates the node for the entities of one broker.</summary>
    /// <param name="broker">Holds the entities.</param>
    /// <param name="connectionClock">The clock for the times in errors. Never the broker clock.</param>
    /// <param name="logger">Gets the refused requests.</param>
    public ManagementNode(IBroker broker, TimeProvider connectionClock, ILogger logger)
    {
        _broker = broker;
        _connectionClock = connectionClock;
        var operations = ManagementOperations.CreateAll(broker.Namespace, new NoSessionLinks());
        var handler = new ManagementRequestHandler(broker, connectionClock, logger, operations);
        _requests = new RequestResponseNode(
            handler, new RequestResponseOptions("statusCode", "statusDescription", MaxRequestSize), connectionClock, logger);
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

    private LinkAttachResult Attach(AttachContext context, string entityPath)
    {
        if (_broker.TryGetEntity(entityPath, out var entity))
        {
            return _requests.Attach(context, entity.Path);
        }

        var error = ErrorMapper.Map(
            new BrokerError(BrokerErrorCode.EntityNotFound),
            new ErrorContext { Host = context.HostName, EntityPath = entityPath },
            _connectionClock.GetUtcNow());
        return new LinkAttachResult { Refusal = error.Error };
    }

    /// <summary>
    /// Links to a session are still refused, so there is none to find, and the broker has no locked session. Every operation on a
    /// session then answers that its lock is lost. https://github.com/thomhurst/Route127/issues/20 replaces this.
    /// </summary>
    private sealed class NoSessionLinks : ISessionLinkFinder
    {
        /// <inheritdoc/>
        public ISessionLock? Find(ConnectionInfo connection, IMessageEntity entity, ReadOnlySpan<byte> linkName) => null;
    }
}
