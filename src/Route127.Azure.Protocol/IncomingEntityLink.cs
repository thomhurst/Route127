using System.Buffers;
using Microsoft.Extensions.Logging;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;
using Route127.Azure.Protocol.Transactions;
using Route127.Logging;

namespace Route127.Azure.Protocol;

/// <summary>Stores the messages of one client link in an entity.</summary>
/// <param name="broker">Has the transactions, and the entity via which messages can go.</param>
/// <param name="entity">The entity of the link.</param>
/// <param name="group">The transfer group of the AMQP session, or null when it is not one.</param>
/// <param name="context">The request of the client.</param>
/// <param name="memory">The budget that counts large messages from their first frame on.</param>
/// <param name="connectionClock">The clock for the times in errors. Never the broker clock.</param>
/// <param name="lostWarnings">Limits the warnings about lost messages.</param>
/// <param name="logger">Gets the refused messages.</param>
/// <param name="metrics">Counts the messages, or null.</param>
internal sealed partial class IncomingEntityLink(
    IBroker broker, IMessageEntity entity, TransferGroup? group, AttachContext context, MemoryBudget memory, TimeProvider connectionClock,
    LogLimit lostWarnings, ILogger logger, EntityMetrics? metrics = null) : IIncomingLink
{
    private readonly IAmqpLink _link = context.Link;

    /// <inheritdoc/>
    /// <remarks>
    /// The answer to a message that is not settled is always accepted or rejected with an error. .NET handles nothing else, and
    /// Go takes every other outcome for success.
    /// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpSender.cs#L320-L330
    /// </remarks>
    public void OnMessage(in IncomingDelivery delivery)
    {
        var reason = Store(delivery, out var count);
        if (reason.IsSuccess)
        {
            metrics?.OnReceived(count);
            LogStored(logger, context.Connection.ConnectionId, delivery.DeliveryId, delivery.Length, entity.Path);
            if (!delivery.Settled)
            {
                _link.Settle(delivery.DeliveryId, new DeliveryOutcome { Kind = OutcomeKind.Accepted, TransactionId = delivery.TransactionId });
            }

            return;
        }

        metrics?.OnRejected(reason.Code, count);
        var error = ErrorMapper.Map(
            reason,
            new ErrorContext { Host = context.HostName, EntityPath = entity.Path, EntityKind = entity.Kind },
            connectionClock.GetUtcNow()).Error;
        if (delivery.Settled)
        {
            // A settled message has no outcome to carry the error, so the end of the link does.
            if (lostWarnings.TryTake(connectionClock, out var unlogged))
            {
                LogLost(logger, context.Connection.ConnectionId, entity.Path, error.Condition, error.Description, unlogged);
            }
            else
            {
                LogRefused(logger, context.Connection.ConnectionId, entity.Path, error.Condition, error.Description);
            }

            _link.Detach(error);
            return;
        }

        LogRefused(logger, context.Connection.ConnectionId, entity.Path, error.Condition, error.Description);
        _link.Settle(delivery.DeliveryId, new DeliveryOutcome { Kind = OutcomeKind.Rejected, Error = error });
        if (reason.Code is BrokerErrorCode.EntityNotFound or BrokerErrorCode.EntityDisabled && delivery.TransactionId.IsEmpty)
        {
            // The entity was deleted or disabled after the link had opened. A new link finds an entity that was created again. In a
            // transaction the link stays, because the client still decides about the rest of the transaction.
            _link.Detach(error);
        }
    }

    /// <inheritdoc/>
    public void OnDetached()
    {
    }

    /// <summary>
    /// Returns the reason why the message, or the whole batch, was not stored, or success. The count is that of the messages, or 1
    /// for a batch that cannot be read.
    /// </summary>
    private BrokerError Store(in IncomingDelivery delivery, out int count)
    {
        count = 1;
        IBrokerTransaction? transaction = null;
        IMessageEntity? via = null;
        if (!delivery.TransactionId.IsEmpty)
        {
            (var reason, transaction) = broker.Transactions.Find(context.Connection, delivery.TransactionId);
            if (transaction is null)
            {
                return reason;
            }

            // Looked up for each message, because the entity can be deleted, and created again, while the link is open.
            if (group is not null && group.IsOther(entity) && !broker.TryGetEntity(group.ViaPath!, out via))
            {
                return new BrokerError(
                    BrokerErrorCode.NotAllowed, $"The transaction sends messages via '{group.ViaPath}', which does not exist any more.");
            }
        }

        return delivery.MessageFormat switch
        {
            0 when delivery.Chunks is { } chunks => StoreLargeMessage(chunks, transaction, via),
            0 => StoreMessage(delivery.Payload, transaction, via),

            // Clients of the service cannot send a larger batch either, whatever the limit for one message is.
            BatchDecoder.MessageFormat when delivery.Chunks is not null => new BrokerError(
                BrokerErrorCode.MessageSizeExceeded, $"A batch can have at most {MessageDecoder.MaxBlockSize} bytes."),
            BatchDecoder.MessageFormat => StoreBatch(delivery.Payload, transaction, via, ref count),
            _ => new BrokerError(BrokerErrorCode.NotSupported, "The message format is not supported."),
        };
    }

    private BrokerError StoreMessage(ReadOnlySpan<byte> payload, IBrokerTransaction? transaction, IMessageEntity? via)
    {
        if (!MessageDecoder.TryDecode(payload, addMissingId: true, out var item, out var invalid))
        {
            return new BrokerError(invalid.Code, invalid.Text);
        }

        return Store(item, transaction, via);
    }

    /// <summary>Stores a message without a copy of its body, and without a moment at which the budget does not count it.</summary>
    private BrokerError StoreLargeMessage(ReceivedChunks chunks, IBrokerTransaction? transaction, IMessageEntity? via)
    {
        if (!MessageDecoder.TryDecode(chunks.Content, addMissingId: true, out var item, out var invalid))
        {
            return new BrokerError(invalid.Code, invalid.Text);
        }

        var items = new ReadOnlySpan<EnqueueItem>(in item);
        MessageChunks.BeginReceive(items, memory, chunks.TakeOver());
        try
        {
            return Store(item, transaction, via);
        }
        finally
        {
            MessageChunks.EndReceive(items, memory);
        }
    }

    private BrokerError Store(in EnqueueItem item, IBrokerTransaction? transaction, IMessageEntity? via) => via is null
        ? entity.Enqueue(item.Message, item.Options, transaction).Error
        : via.EnqueueTransfer(entity.Path, item.Message, item.Options, transaction!).Error;

    private BrokerError StoreBatch(ReadOnlySpan<byte> payload, IBrokerTransaction? transaction, IMessageEntity? via, ref int count)
    {
        if (!BatchDecoder.TryDecode(payload, out var batch, out var invalid))
        {
            return new BrokerError(invalid.Code, invalid.Text);
        }

        using (batch)
        {
            count = batch.Items.Length;
            if (via is not null)
            {
                return via.EnqueueTransferBatch(entity.Path, batch.Items, transaction!);
            }

            // The client gets one answer without numbers, but the broker needs room for them.
            var numbers = ArrayPool<long>.Shared.Rent(batch.Items.Length);
            try
            {
                return entity.EnqueueBatch(batch.Items, numbers, transaction);
            }
            finally
            {
                ArrayPool<long>.Shared.Return(numbers);
            }
        }
    }

    [LoggerMessage(EventId = 7, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: refused a message for {Entity} with {Condition}: {Description}")]
    private static partial void LogRefused(ILogger logger, string connectionId, LogText entity, string condition, string? description);

    [LoggerMessage(EventId = 10, Level = LogLevel.Warning, Message = "Connection {ConnectionId}: a message for {Entity} that was sent settled is lost, and its link ends, with {Condition}: {Description} Such warnings left out since the last one, at most 10 a minute: {UnloggedWarnings}.")]
    private static partial void LogLost(
        ILogger logger, string connectionId, LogText entity, string condition, string? description, long unloggedWarnings);

    [LoggerMessage(EventId = 13, Level = LogLevel.Trace, Message = "Connection {ConnectionId}: stored delivery {DeliveryId} of {Size} bytes in {Entity}.")]
    private static partial void LogStored(ILogger logger, string connectionId, uint deliveryId, long size, LogText entity);
}
