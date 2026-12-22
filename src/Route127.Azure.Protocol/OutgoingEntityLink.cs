using System.Buffers;
using Microsoft.Extensions.Logging;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;

namespace Route127.Azure.Protocol;

/// <summary>Delivers the messages of an entity on one client link, and settles them as the client asks.</summary>
/// <remarks>
/// The end of the link closes the consumer but settles nothing. The locks of its messages stay until they are settled or end.
/// </remarks>
internal sealed partial class OutgoingEntityLink(
    IMessageEntity entity, IAmqpLink link, ReceiveMode mode, string connectionId, TimeProvider connectionClock, ILogger logger)
    : IOutgoingLink, IDeliverySink
{
    // Enough for the usual message, whose annotations are only those of the broker.
    private const int StackPrefixLength = 512;

    // Set by Open, before the link has an endpoint.
    private IConsumer _consumer = null!;

    // Whether the link refused a delivery since the last flow. Then the consumer can be blocked.
    private bool _hasRefused;

    /// <summary>Adds the consumer. Called once, before the engine gets this object.</summary>
    public BrokerError Open()
    {
        var result = entity.AddConsumer(this, new ConsumerOptions(mode));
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
    public void OnDetached() => _consumer.Close();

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
            LogNoOutcome(logger, connectionId, entity.Path);
            return;
        }

        if (Settle(deliveryTag, outcome) is not { } error)
        {
            link.Settle(deliveryId, new DeliveryOutcome { Kind = outcome.Kind });
            return;
        }

        LogNotSettled(logger, connectionId, entity.Path, error.Condition, error.Description);
        link.Settle(deliveryId, new DeliveryOutcome { Kind = OutcomeKind.Rejected, Error = error });
    }

    /// <inheritdoc/>
    public bool TryDeliver(in OutgoingDelivery delivery)
    {
        var length = MessageEncoder.GetMaxPrefixLength(delivery);
        if (length <= StackPrefixLength)
        {
            return TryDeliver(delivery, stackalloc byte[StackPrefixLength]);
        }

        var rented = ArrayPool<byte>.Shared.Rent(length);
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

        var isSent = link.TrySend(new LinkTransfer
        {
            DeliveryTag = tag,
            Settled = mode == ReceiveMode.ReceiveAndDelete,
            Prefix = prefix[..MessageEncoder.WritePrefix(delivery, prefix)],
            Payload = MessageEncoder.GetPayload(delivery),
        });
        if (!isSent)
        {
            Volatile.Write(ref _hasRefused, true);
        }

        return isSent;
    }

    /// <inheritdoc/>
    public void OnDrained() => link.CompleteDrain();

    /// <inheritdoc/>
    public void OnClosed(BrokerError reason) => link.Detach(Map(reason));

    /// <summary>Returns the reason why the message was not settled, or null.</summary>
    private AmqpErrorInfo? Settle(ReadOnlySpan<byte> deliveryTag, in DeliveryOutcome outcome)
    {
        if (!outcome.TransactionId.IsEmpty)
        {
            // https://github.com/thomhurst/Route127/issues/35
            return Map(new BrokerError(BrokerErrorCode.NotSupported, "Settling in a transaction is not supported yet."));
        }

        // The byte order of MessageEncoder.WriteDeliveryTag. The engine passes back the tag of TryDeliver, never one from the client.
        var lockToken = new Guid(deliveryTag);
        try
        {
            if (DispositionMapper.TryMap(outcome, out var settlement, out var error))
            {
                error = entity.Settle(lockToken, settlement);
            }

            return error.IsSuccess ? null : Map(error);
        }
        catch (AmqpDecodeException exception)
        {
            return new AmqpErrorInfo(ErrorConditions.DecodeError, exception.Message);
        }
        catch (ArgumentException)
        {
            // From the rewriter. The message keeps its lock, so the client can settle it in another way.
            return Map(new BrokerError(BrokerErrorCode.InvalidArgument, "The message would have too many application properties."));
        }
    }

    private AmqpErrorInfo Map(in BrokerError error) => ErrorMapper.Map(
        error, new ErrorContext { EntityPath = entity.Path, EntityKind = entity.Kind }, connectionClock.GetUtcNow()).Error;

    [LoggerMessage(EventId = 8, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: did not settle a message of {Entity} with {Condition}: {Description}")]
    private static partial void LogNotSettled(ILogger logger, string connectionId, string entity, string condition, string? description);

    [LoggerMessage(EventId = 9, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: the client settled a message of {Entity} without an outcome. It stays locked until its lock ends.")]
    private static partial void LogNoOutcome(ILogger logger, string connectionId, string entity);
}
