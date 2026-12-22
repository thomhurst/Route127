using Microsoft.Extensions.Logging;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;

namespace Route127.Azure.Protocol;

/// <summary>Connects links to the queues, topics, subscriptions and subqueues of a broker.</summary>
/// <remarks>
/// It answers every address, so it is the last node of <see cref="ServiceBusLinkResolver"/>. A feature with an address of its
/// own, such as <c>$management</c>, is another <see cref="ILinkNode"/> before it.
/// </remarks>
internal sealed class EntityLinkResolver(IBroker broker, TimeProvider connectionClock, ILogger logger) : ILinkNode
{
    /// <summary>How many messages a client can send before it has to wait for more credit. Our own choice.</summary>
    internal const uint SendCredit = 1_000;

    private static ReadOnlySpan<byte> SessionFilter => "com.microsoft:session-filter"u8;

    /// <inheritdoc/>
    public bool TryAttach(AttachContext context, CancellationToken ct, out ValueTask<LinkAttachResult> result)
    {
        result = new(Attach(context));
        return true;
    }

    private LinkAttachResult Attach(AttachContext context)
    {
        var path = LinkAddress.GetPath(context.Address ?? "");
        if (!broker.TryGetEntity(path, out var entity))
        {
            return Refuse(new BrokerError(BrokerErrorCode.EntityNotFound), path);
        }

        return context.Direction == LinkDirection.Incoming ? AttachSender(context, entity) : AttachReceiver(context, entity);
    }

    private LinkAttachResult AttachSender(AttachContext context, IMessageEntity entity)
    {
        // Messages enter a subqueue only when the broker moves them, and a subscription only through its topic.
        if (entity.Kind is not (EntityKind.Queue or EntityKind.Topic))
        {
            return Refuse(new BrokerError(BrokerErrorCode.NotAllowed, "Messages cannot be sent to a subscription or a subqueue."), entity.Path);
        }

        var maxMessageSize = entity.Kind == EntityKind.Queue
            ? broker.Namespace.GetQueue(entity.Path)?.MaxMessageSizeInKilobytes
            : broker.Namespace.GetTopic(entity.Path)?.MaxMessageSizeInKilobytes;
        if (maxMessageSize is not { } kilobytes)
        {
            // Every description has a limit, so the entity was deleted after it was found.
            return Refuse(new BrokerError(BrokerErrorCode.EntityNotFound), entity.Path);
        }

        context.Link.GrantCredit(SendCredit);
        return new LinkAttachResult
        {
            Incoming = new IncomingEntityLink(entity, context.Link, context.Connection.ConnectionId, connectionClock, logger),
            MaxMessageSize = (ulong)kilobytes * 1024,
        };
    }

    private LinkAttachResult AttachReceiver(AttachContext context, IMessageEntity entity)
    {
        var filters = new AmqpMapReader(context.EncodedFilter.Span);
        if (filters.MoveNext())
        {
            // https://github.com/thomhurst/Route127/issues/20 accepts sessions.
            return filters.KeyEquals(SessionFilter)
                ? Refuse(new BrokerError(BrokerErrorCode.NotSupported, "Receiving from a session is not supported yet."), entity.Path)
                : new LinkAttachResult { Refusal = ErrorMapper.UnsupportedFilter(context.Name, connectionClock.GetUtcNow()).Error };
        }

        if (entity.Sessions is not null)
        {
            return new LinkAttachResult { Refusal = ErrorMapper.SessionRequired(connectionClock.GetUtcNow()).Error };
        }

        // Every SDK asks for receive-and-delete with this settle mode.
        var mode = context.SenderSettleMode == SenderSettleMode.Settled ? ReceiveMode.ReceiveAndDelete : ReceiveMode.PeekLock;
        var link = new OutgoingEntityLink(entity, context.Link, mode, context.Connection.ConnectionId, connectionClock, logger);
        var error = link.Open();

        return error.IsSuccess ? new LinkAttachResult { Outgoing = link } : Refuse(error, entity.Path);
    }

    private LinkAttachResult Refuse(in BrokerError error, string path) => new()
    {
        Refusal = ErrorMapper.Map(error, new ErrorContext { EntityPath = path }, connectionClock.GetUtcNow()).Error,
    };
}
