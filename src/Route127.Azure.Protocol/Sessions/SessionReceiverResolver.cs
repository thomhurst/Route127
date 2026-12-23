using Microsoft.Extensions.Logging;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;

namespace Route127.Azure.Protocol.Sessions;

/// <summary>Locks a session for a link that asks for one, and connects the link to it.</summary>
internal sealed class SessionReceiverResolver(
    SessionLinks links, ITransactionManager transactions, TimeProvider connectionClock, ILogger logger, MessageMetrics? metrics = null)
{
    /// <summary>How long a client waits for the next available session when it does not say so.</summary>
    /// <remarks>https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_sessions.py#L1549</remarks>
    internal static readonly TimeSpan DefaultWait = TimeSpan.FromSeconds(65);

    private static ReadOnlySpan<byte> TimeoutProperty => "com.microsoft:timeout"u8;

    private static ReadOnlySpan<byte> LockedUntilProperty => "com.microsoft:locked-until-utc"u8;

    /// <summary>Accepts or refuses the link. Waits only for the next available session, and then holds no thread.</summary>
    /// <param name="context">The request of the client.</param>
    /// <param name="entity">The entity to receive from.</param>
    /// <param name="filter">The session that the client asks for.</param>
    /// <param name="mode">The receive mode.</param>
    /// <param name="ct">Cancelled when the link, its AMQP session or its connection ends.</param>
    public ValueTask<LinkAttachResult> AttachAsync(
        AttachContext context, IMessageEntity entity, SessionFilter filter, ReceiveMode mode, CancellationToken ct)
    {
        if (entity.Sessions is not { } sessions)
        {
            return new(Refuse(
                context,
                new BrokerError(BrokerErrorCode.NotAllowed, "The entity does not require sessions, so a receiver cannot ask for one."),
                entity, filter));
        }

        if (!TryReadWait(context.EncodedProperties.Span, out var wait))
        {
            return new(Refuse(
                context,
                new BrokerError(BrokerErrorCode.InvalidArgument, "The link property 'com.microsoft:timeout' is not a valid number of milliseconds."),
                entity, filter));
        }

        return AcceptAsync(context, entity, sessions, filter, mode, wait, ct);
    }

    private async ValueTask<LinkAttachResult> AcceptAsync(
        AttachContext context,
        IMessageEntity entity,
        ISessionManager sessions,
        SessionFilter filter,
        ReceiveMode mode,
        TimeSpan wait,
        CancellationToken ct)
    {
        var accepted = await sessions.AcceptAsync(filter.SessionId, wait, ct).ConfigureAwait(false);
        if (!accepted.IsSuccess)
        {
            return Refuse(context, accepted.Error, entity, filter);
        }

        // If the client has gone by now, the engine still gets the endpoint and detaches it, which releases the session.
        var session = links.Add(context, entity, accepted.Value);
        var counters = metrics?.Find(entity.Path);
        var link = new OutgoingEntityLink(entity, transactions, context, mode, connectionClock, logger, session, counters);
        var error = link.Open();
        if (!error.IsSuccess)
        {
            session.End();
            return Refuse(context, error, entity, filter);
        }

        return new LinkAttachResult
        {
            Outgoing = link,
            Observer = counters,
            EncodedFilter = filter.EncodeReply(session.Lock.SessionId),
            EncodedProperties = EncodeProperties(session.Lock.LockedUntil),
        };
    }

    /// <summary>Reads how long the client wants to wait. Returns false when the value is not a number of milliseconds.</summary>
    /// <remarks>
    /// There is no upper limit, because a Python test asks for 70 seconds and waits for more than 65:
    /// https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_sessions.py#L1549
    /// </remarks>
    private static bool TryReadWait(ReadOnlySpan<byte> properties, out TimeSpan wait)
    {
        wait = DefaultWait;
        try
        {
            if (!AmqpMapReader.TryFind(properties, TimeoutProperty, out var value))
            {
                return true;
            }

            var reader = new AmqpReader(value);
            if (reader.TryReadNull())
            {
                return true;
            }

            var milliseconds = reader.ReadInt64();

            // The SDKs send a uint. A value outside its range could overflow the time.
            wait = TimeSpan.FromMilliseconds(Math.Clamp(milliseconds, 0, uint.MaxValue));
            return milliseconds >= 0;
        }
        catch (AmqpDecodeException)
        {
            return false;
        }
    }

    /// <summary>Encodes the link properties that tell a receiver when its session lock ends.</summary>
    /// <remarks>
    /// The value is a long with the ticks of .NET, not a timestamp.
    /// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpReceiver.cs#L287-L341
    /// It is cut to a whole millisecond, because a renewal reports the end as a timestamp. Otherwise a renewal at once could
    /// move the reported end back.
    /// </remarks>
    private static ReadOnlyMemory<byte> EncodeProperties(DateTimeOffset lockedUntil)
    {
        var buffer = new byte[64];
        var writer = new AmqpWriter(buffer);
        var map = writer.BeginMap();
        writer.WriteSymbol(LockedUntilProperty);
        writer.WriteInt64(AmqpTimestamp.ToDateTime(AmqpTimestamp.FromDateTime(lockedUntil.UtcDateTime)).Ticks);
        writer.EndMap(map, 1);

        return buffer.AsMemory(0, (int)writer.BytesWritten);
    }

    private LinkAttachResult Refuse(AttachContext context, in BrokerError error, IMessageEntity entity, in SessionFilter filter) => new()
    {
        Refusal = ErrorMapper.Map(
            error,
            new ErrorContext { Host = context.HostName, EntityPath = entity.Path, EntityKind = entity.Kind, SessionId = filter.SessionId },
            connectionClock.GetUtcNow()).Error,
    };
}
