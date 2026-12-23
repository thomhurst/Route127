using System.Buffers;
using Microsoft.Extensions.Logging;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;
using Route127.Logging;

namespace Route127.Azure.Protocol;

/// <summary>Stores the messages of one client link in an entity.</summary>
internal sealed partial class IncomingEntityLink(
    IMessageEntity entity, AttachContext context, TimeProvider connectionClock, LogLimit lostWarnings, ILogger logger,
    EntityMetrics? metrics = null) : IIncomingLink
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
            LogStored(logger, context.Connection.ConnectionId, delivery.DeliveryId, delivery.Payload.Length, entity.Path);
            if (!delivery.Settled)
            {
                _link.Settle(delivery.DeliveryId, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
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
        if (reason.Code is BrokerErrorCode.EntityNotFound or BrokerErrorCode.EntityDisabled)
        {
            // The entity was deleted or disabled after the link had opened. A new link finds an entity that was created again.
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
        if (!delivery.TransactionId.IsEmpty)
        {
            // https://github.com/thomhurst/Route127/issues/35
            return new BrokerError(BrokerErrorCode.NotSupported, "Sending in a transaction is not supported yet.");
        }

        return delivery.MessageFormat switch
        {
            0 => StoreMessage(delivery.Payload),
            BatchDecoder.MessageFormat => StoreBatch(delivery.Payload, ref count),
            _ => new BrokerError(BrokerErrorCode.NotSupported, "The message format is not supported."),
        };
    }

    private BrokerError StoreMessage(ReadOnlySpan<byte> payload) => MessageDecoder.TryDecode(payload, addMissingId: true, out var item, out var invalid)
        ? entity.Enqueue(item.Message, item.Options).Error
        : new BrokerError(invalid.Code, invalid.Text);

    private BrokerError StoreBatch(ReadOnlySpan<byte> payload, ref int count)
    {
        if (!BatchDecoder.TryDecode(payload, out var batch, out var invalid))
        {
            return new BrokerError(invalid.Code, invalid.Text);
        }

        using (batch)
        {
            count = batch.Items.Length;

            // The client gets one answer without numbers, but the broker needs room for them.
            var numbers = ArrayPool<long>.Shared.Rent(batch.Items.Length);
            try
            {
                return entity.EnqueueBatch(batch.Items, numbers);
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
    private static partial void LogStored(ILogger logger, string connectionId, uint deliveryId, int size, LogText entity);
}
