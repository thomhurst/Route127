using System.Buffers;
using Microsoft.Extensions.Logging;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;

namespace Route127.Azure.Protocol;

/// <summary>Stores the messages of one client link in an entity.</summary>
internal sealed partial class IncomingEntityLink(
    IMessageEntity entity, IAmqpLink link, string connectionId, TimeProvider connectionClock, ILogger logger) : IIncomingLink
{
    /// <inheritdoc/>
    /// <remarks>
    /// The answer to a message that is not settled is always accepted or rejected with an error. .NET handles nothing else, and
    /// Go takes every other outcome for success.
    /// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpSender.cs#L320-L330
    /// </remarks>
    public void OnMessage(in IncomingDelivery delivery)
    {
        if (Store(delivery) is not { } error)
        {
            if (!delivery.Settled)
            {
                link.Settle(delivery.DeliveryId, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
            }

            return;
        }

        LogRefused(logger, connectionId, entity.Path, error.Condition, error.Description);
        if (delivery.Settled)
        {
            // A settled message has no outcome to carry the error, so the end of the link does.
            link.Detach(error);
            return;
        }

        link.Settle(delivery.DeliveryId, new DeliveryOutcome { Kind = OutcomeKind.Rejected, Error = error });
    }

    /// <inheritdoc/>
    public void OnDetached()
    {
    }

    /// <summary>Returns the reason why the message, or the whole batch, was not stored, or null.</summary>
    private AmqpErrorInfo? Store(in IncomingDelivery delivery)
    {
        if (!delivery.TransactionId.IsEmpty)
        {
            // https://github.com/thomhurst/Route127/issues/35
            return Map(new BrokerError(BrokerErrorCode.NotSupported, "Sending in a transaction is not supported yet."));
        }

        return delivery.MessageFormat switch
        {
            0 => StoreMessage(delivery.Payload),
            BatchDecoder.MessageFormat => StoreBatch(delivery.Payload),
            _ => Map(new BrokerError(BrokerErrorCode.NotSupported, "The message format is not supported.")),
        };
    }

    private AmqpErrorInfo? StoreMessage(ReadOnlySpan<byte> payload)
    {
        if (!MessageDecoder.TryDecode(payload, out var item, out var invalid))
        {
            return Map(invalid);
        }

        var error = entity.Enqueue(item.Message, item.Options).Error;
        return error.IsSuccess ? null : Map(error);
    }

    private AmqpErrorInfo? StoreBatch(ReadOnlySpan<byte> payload)
    {
        if (!BatchDecoder.TryDecode(payload, out var batch, out var invalid))
        {
            return Map(invalid);
        }

        using (batch)
        {
            // The client gets one answer without numbers, but the broker needs room for them.
            var numbers = ArrayPool<long>.Shared.Rent(batch.Items.Length);
            try
            {
                var error = entity.EnqueueBatch(batch.Items, numbers);
                return error.IsSuccess ? null : Map(error);
            }
            finally
            {
                ArrayPool<long>.Shared.Return(numbers);
            }
        }
    }

    private AmqpErrorInfo Map(in MessageDecodeError error) => error.Kind == MessageDecodeErrorKind.InvalidAmqp
        ? new AmqpErrorInfo(ErrorConditions.DecodeError, error.Text)
        : Map(new BrokerError(error.Code, error.Text));

    private AmqpErrorInfo Map(in BrokerError error) => ErrorMapper.Map(
        error, new ErrorContext { EntityPath = entity.Path, EntityKind = entity.Kind }, connectionClock.GetUtcNow()).Error;

    [LoggerMessage(EventId = 7, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: refused a message for {Entity} with {Condition}: {Description}")]
    private static partial void LogRefused(ILogger logger, string connectionId, string entity, string condition, string? description);
}
