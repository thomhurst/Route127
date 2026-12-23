using System.Buffers;
using Microsoft.Extensions.Logging;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;
using Route127.Azure.Protocol.Sessions;
using Route127.Logging;

namespace Route127.Azure.Protocol;

/// <summary>Delivers the messages of an entity on one client link, and settles them as the client asks.</summary>
/// <remarks>
/// The end of the link closes the consumer but settles nothing. The locks of its messages stay until they are settled or end,
/// unless the link has a session: it releases the session, whose lock is also that of its messages.
/// </remarks>
internal sealed partial class OutgoingEntityLink(
    IMessageEntity entity,
    ITransactionManager transactions,
    AttachContext context,
    ReceiveMode mode,
    TimeProvider connectionClock,
    ILogger logger,
    SessionLinks.SessionLink? session = null,
    EntityMetrics? metrics = null)
    : IOutgoingLink, IDeliverySink
{
    // Enough for the usual message, whose annotations are only those of the broker.
    private const int StackPrefixLength = 512;

    private readonly IAmqpLink _link = context.Link;

    // Set by Open, before the link has an endpoint.
    private IConsumer _consumer = null!;

    // Whether the link refused a delivery since the last flow. Then the consumer can be blocked.
    private bool _hasRefused;

    /// <summary>Adds the consumer. Called once, before the engine gets this object.</summary>
    public BrokerError Open()
    {
        var result = entity.AddConsumer(this, new ConsumerOptions(mode, session?.Lock));
        if (result.IsSuccess)
        {
            _consumer = result.Value;
        }

        return result.Error;
    }

    /// <inheritdoc/>
    public void OnFlow(uint credit, bool drain)
    {
        _consumer.UpdateCredit(credit, drain: false);

        // The credit of the broker can be higher than that of the link, when a delivery came between the flow and this call.
        // The link then refuses a delivery for lack of credit, and the engine does not call OnWritable for that. Read after
        // UpdateCredit, which waits for a delivery that is being refused.
        if (Interlocked.Exchange(ref _hasRefused, false))
        {
            _consumer.NotifyWritable();
        }

        if (drain)
        {
            _consumer.UpdateCredit(credit, drain: true);
        }
    }

    /// <inheritdoc/>
    public void OnWritable() => _consumer.NotifyWritable();

    /// <inheritdoc/>
    public void OnDetached()
    {
        // The consumer first, because the broker would otherwise report the end of the session to it.
        _consumer.Close();
        session?.End();
    }

    /// <inheritdoc/>
    /// <remarks>
    /// Success repeats the outcome of the client. Java compares its type, and .NET fails when a rejected outcome has an error.
    /// https://github.com/Azure/azure-sdk-for-java/blob/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/core/azure-core-amqp/src/main/java/com/azure/core/amqp/implementation/handler/ReceiverUnsettledDeliveries.java#L190-L259
    /// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpReceiver.cs#L698-L724
    /// </remarks>
    public void OnDisposition(uint deliveryId, ReadOnlySpan<byte> deliveryTag, in DeliveryOutcome outcome)
    {
        if (outcome.Kind == OutcomeKind.None && outcome.TransactionId.IsEmpty)
        {
            // The engine passes this on only when the client has settled the delivery, so no answer can reach the client.
            // The lock ends in its own time.
            LogNoOutcome(logger, context.Connection.ConnectionId, entity.Path);
            return;
        }

        if (Settle(deliveryTag, outcome) is not { } error)
        {
            LogSettled(logger, context.Connection.ConnectionId, deliveryId, entity.Path, outcome.Kind);
            _link.Settle(
                deliveryId,
                new DeliveryOutcome
                {
                    Kind = outcome.Kind,
                    UndeliverableHere = outcome.UndeliverableHere,
                    TransactionId = outcome.TransactionId,
                });
            return;
        }

        LogNotSettled(logger, context.Connection.ConnectionId, entity.Path, error.Condition, error.Description);
        _link.Settle(deliveryId, new DeliveryOutcome { Kind = OutcomeKind.Rejected, Error = error, TransactionId = outcome.TransactionId });
    }

    /// <inheritdoc/>
    public bool TryDeliver(in OutgoingDelivery delivery)
    {
        var length = MessageEncoder.GetMaxPrefixLength(delivery);
        if (length <= StackPrefixLength)
        {
            return TryDeliver(delivery, stackalloc byte[StackPrefixLength]);
        }

        byte[] rented;
        try
        {
            rented = ArrayPool<byte>.Shared.Rent(length);
        }
        catch (OutOfMemoryException)
        {
            // The broker is in the middle of a change. The message stays there, and the client can open a new link.
            _link.Detach(ErrorMapper.OutOfMemory);
            return false;
        }

        try
        {
            return TryDeliver(delivery, rented);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    private bool TryDeliver(in OutgoingDelivery delivery, Span<byte> prefix)
    {
        Span<byte> tag = stackalloc byte[MessageEncoder.DeliveryTagLength];
        MessageEncoder.WriteDeliveryTag(delivery, tag);

        var chunks = delivery.Message.Chunks;
        var isSent = _link.TrySend(new LinkTransfer
        {
            DeliveryTag = tag,
            Settled = mode == ReceiveMode.ReceiveAndDelete,
            Prefix = prefix[..MessageEncoder.WritePrefix(delivery, prefix)],
            Payload = MessageEncoder.GetPayload(delivery),
            Rest = chunks?.First,
            RestLength = chunks?.Length ?? 0,
        });
        if (!isSent)
        {
            Volatile.Write(ref _hasRefused, true);
        }

        return isSent;
    }

    /// <inheritdoc/>
    public void OnDrained() => _link.CompleteDrain();

    /// <inheritdoc/>
    public void OnClosed(BrokerError reason)
    {
        AmqpErrorInfo error;
        try
        {
            error = Map(reason);
        }
        catch (OutOfMemoryException)
        {
            // A timer can be the caller, and other links can wait for their turn.
            error = ErrorMapper.OutOfMemory;
        }

        _link.Detach(error);
    }

    /// <summary>Returns the reason why the message was not settled, or null. In a transaction, the message is settled at the commit.</summary>
    private AmqpErrorInfo? Settle(ReadOnlySpan<byte> deliveryTag, in DeliveryOutcome outcome)
    {
        IBrokerTransaction? transaction = null;
        if (!outcome.TransactionId.IsEmpty)
        {
            (var reason, transaction) = transactions.Find(context.Connection, outcome.TransactionId);
            if (transaction is null)
            {
                return Map(reason);
            }
        }

        // The byte order of MessageEncoder.WriteDeliveryTag. The engine passes back the tag of TryDeliver, never one from the client.
        var lockToken = new Guid(deliveryTag);
        if (DispositionMapper.TryMap(outcome, out var settlement, out var error))
        {
            error = entity.Settle(lockToken, settlement with { SessionId = session?.Lock.SessionId }, transaction);
            if (error.IsSuccess)
            {
                metrics?.OnSettled(settlement.Kind, 1);
            }
        }

        if (error.IsSuccess)
        {
            return null;
        }

        if (outcome.IsSettled && transaction is not null)
        {
            // The client cannot get the answer, and would take the success of a commit for that of the settlement.
            transactions.RefuseCommit(transaction);
        }

        return Map(error);
    }

    private AmqpErrorInfo Map(in BrokerError error) => ErrorMapper.Map(
        error,
        new ErrorContext { Host = context.HostName, EntityPath = entity.Path, EntityKind = entity.Kind },
        connectionClock.GetUtcNow()).Error;

    [LoggerMessage(EventId = 8, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: did not settle a message of {Entity} with {Condition}: {Description}")]
    private static partial void LogNotSettled(ILogger logger, string connectionId, LogText entity, string condition, string? description);

    [LoggerMessage(EventId = 9, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: the client settled a message of {Entity} without an outcome. It stays locked until its lock ends.")]
    private static partial void LogNoOutcome(ILogger logger, string connectionId, LogText entity);

    [LoggerMessage(EventId = 14, Level = LogLevel.Trace, Message = "Connection {ConnectionId}: settled delivery {DeliveryId} of {Entity} as {Outcome}.")]
    private static partial void LogSettled(ILogger logger, string connectionId, uint deliveryId, LogText entity, OutcomeKind outcome);
}
