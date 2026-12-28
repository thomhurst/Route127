using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;
using Route127.Azure.Protocol.Sessions;
using Route127.Azure.Protocol.Transactions;
using Route127.Logging;

namespace Route127.Azure.Protocol;

/// <summary>Connects links to the queues, topics, subscriptions and subqueues of a broker.</summary>
/// <remarks>
/// It answers every address, so it is the last node of <see cref="ServiceBusLinkResolver"/>. A feature with an address of its
/// own, such as <c>$management</c>, is another <see cref="ILinkNode"/> before it.
/// </remarks>
internal sealed class EntityLinkResolver(
    IBroker broker, SessionLinks sessionLinks, TransferGroups transferGroups, MemoryBudget memory, TimeProvider connectionClock,
    ILogger logger, MessageMetrics? metrics = null)
    : ILinkNode
{
    /// <summary>How many messages a client can send before it has to wait for more credit. Our own choice.</summary>
    internal const uint SendCredit = 1_000;

    // For all links together, because a client can open a new link after each lost message. 10 is our own choice.
    private readonly LogLimit _lostWarnings = new(events: 10);
    private readonly SessionReceiverResolver _sessionReceivers = new(sessionLinks, broker.Transactions, connectionClock, logger, metrics);

    // Older clients name the destination of a sender with it, and use the address for the entity on the way.
    private static ReadOnlySpan<byte> TransferDestinationProperty => "com.microsoft:transfer-destination-address"u8;

    private static ReadOnlySpan<byte> MaxBatchSizeProperty => "com.microsoft:max-message-batch-size"u8;

    /// <inheritdoc/>
    public bool TryAttach(AttachContext context, CancellationToken ct, out ValueTask<LinkAttachResult> result)
    {
        result = Attach(context, ct);
        return true;
    }

    private ValueTask<LinkAttachResult> Attach(AttachContext context, CancellationToken ct)
    {
        var path = LinkAddress.GetPath(context.Address ?? "");
        if (!broker.TryGetEntity(path, out var entity))
        {
            return new(Refuse(context, new BrokerError(BrokerErrorCode.EntityNotFound), path));
        }

        if (HasTransferDestination(context.EncodedProperties.Span))
        {
            return new(Refuse(
                context,
                new BrokerError(
                    BrokerErrorCode.NotSupported, "The link property 'com.microsoft:transfer-destination-address' is not supported."),
                entity.Path));
        }

        var group = transferGroups.Find(context.SessionKey);
        if (context.Direction == LinkDirection.Outgoing && group is not null && group.IsOther(entity))
        {
            // .NET then opens a new session, in which this entity can be the first one.
            // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L684
            return new(Refuse(
                context,
                new BrokerError(
                    BrokerErrorCode.NotAllowed,
                    $"The AMQP session uses transactions across entities via '{group.ViaPath}', so it cannot receive from another queue or topic."),
                entity.Path));
        }

        var attach = context.Direction == LinkDirection.Incoming
            ? new(AttachSender(context, entity, group))
            : AttachReceiver(context, entity, ct);
        if (attach.IsCompletedSuccessfully)
        {
            var result = attach.Result;
            if (result.Refusal is not null)
            {
                return new(result);
            }

            attach = new(result);
        }

        // A receiver that waits for a session counts from now on, because later links depend on the order.
        transferGroups.OnEntityLink(context.SessionKey, entity);
        return attach;
    }

    private static bool HasTransferDestination(ReadOnlySpan<byte> properties)
    {
        try
        {
            return AmqpMapReader.TryFind(properties, TransferDestinationProperty, out var value) && new AmqpReader(value).PeekType() != AmqpType.Null;
        }
        catch (AmqpDecodeException)
        {
            // As for a link that has no properties.
            return false;
        }
    }

    private LinkAttachResult AttachSender(AttachContext context, IMessageEntity entity, TransferGroup? group)
    {
        var limit = entity.GetSendLimit();
        if (!limit.IsSuccess)
        {
            return Refuse(context, limit.Error, entity.Path);
        }

        context.Link.GrantCredit(SendCredit);
        var counters = metrics?.Find(entity.Path);
        return new LinkAttachResult
        {
            Incoming = new IncomingEntityLink(broker, entity, group, context, memory, connectionClock, _lostWarnings, logger, counters),
            Observer = counters,
            MaxMessageSize = (ulong)limit.Value,
            EncodedProperties = EncodeSenderProperties(Math.Min(limit.Value, MessageDecoder.MaxBlockSize)),
        };
    }

    /// <summary>
    /// Encodes the link properties that tell a sender the largest batch. That is never above 1 MB, also when a message can be larger:
    /// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-premium-messaging#large-messages-support
    /// </summary>
    /// <remarks>
    /// The value has to be a long. .NET ignores every other type and then assumes 1 MB.
    /// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpSender.cs#L655-L667
    /// </remarks>
    private static ReadOnlyMemory<byte> EncodeSenderProperties(long maxBatchSize)
    {
        var buffer = new byte[64];
        var writer = new AmqpWriter(buffer);
        var map = writer.BeginMap();
        writer.WriteSymbol(MaxBatchSizeProperty);
        writer.WriteInt64(maxBatchSize);
        writer.EndMap(map, 1);

        return buffer.AsMemory(0, (int)writer.BytesWritten);
    }

    private ValueTask<LinkAttachResult> AttachReceiver(AttachContext context, IMessageEntity entity, CancellationToken ct)
    {
        // Every SDK asks for receive-and-delete with this settle mode.
        var mode = context.SenderSettleMode == SenderSettleMode.Settled ? ReceiveMode.ReceiveAndDelete : ReceiveMode.PeekLock;
        if (!TryReadFilters(context, entity, out var session, out var refusal))
        {
            return new(refusal);
        }

        return session is { } filter
            ? _sessionReceivers.AttachAsync(context, entity, filter, mode, ct)
            : new(AttachReceiver(context, entity, mode));
    }

    private LinkAttachResult AttachReceiver(AttachContext context, IMessageEntity entity, ReceiveMode mode)
    {
        if (entity.Sessions is not null)
        {
            return new LinkAttachResult { Refusal = ErrorMapper.SessionRequired(connectionClock.GetUtcNow()).Error };
        }

        var counters = metrics?.Find(entity.Path);
        var link = new OutgoingEntityLink(entity, broker.Transactions, context, mode, connectionClock, logger, metrics: counters);
        var error = link.Open();

        return error.IsSuccess ? new LinkAttachResult { Outgoing = link, Observer = counters } : Refuse(context, error, entity.Path);
    }

    /// <summary>
    /// Reads the filters of a receiver. Returns false with the answer when one is invalid or not supported, because a receiver
    /// would otherwise get messages that it did not ask for.
    /// </summary>
    private bool TryReadFilters(
        AttachContext context, IMessageEntity entity, out SessionFilter? session, [NotNullWhen(false)] out LinkAttachResult? refusal)
    {
        session = null;
        refusal = null;
        try
        {
            var filters = new AmqpMapReader(context.EncodedFilter.Span);
            while (filters.MoveNext())
            {
                if (!filters.KeyEquals(SessionFilter.Key))
                {
                    refusal = new LinkAttachResult { Refusal = ErrorMapper.UnsupportedFilter(context.Name, connectionClock.GetUtcNow()).Error };
                    return false;
                }

                if (session is not null)
                {
                    refusal = Refuse(
                        context, new BrokerError(BrokerErrorCode.InvalidArgument, "The session filter occurs more than once."), entity.Path);
                    return false;
                }

                if (!SessionFilter.TryRead(filters.Value, out var filter))
                {
                    refusal = Refuse(
                        context, new BrokerError(BrokerErrorCode.InvalidArgument, "The session filter is neither a string nor null."), entity.Path);
                    return false;
                }

                session = filter;
            }

            return true;
        }
        catch (AmqpDecodeException exception)
        {
            refusal = Refuse(
                context, new BrokerError(BrokerErrorCode.InvalidArgument, $"The filters are invalid. {exception.Message}"), entity.Path);
            return false;
        }
    }

    private LinkAttachResult Refuse(AttachContext context, in BrokerError error, string path) => new()
    {
        Refusal = ErrorMapper.Map(
            error, new ErrorContext { Host = context.HostName, EntityPath = path }, connectionClock.GetUtcNow()).Error,
    };
}
