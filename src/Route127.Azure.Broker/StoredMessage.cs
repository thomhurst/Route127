using System.Runtime.CompilerServices;
using Route127.Memory;

namespace Route127.Azure.Broker;

/// <summary>The state of a message in a <see cref="MessageStore"/>. The values index the bitmaps of a segment.</summary>
internal enum StoredState : byte
{
    /// <summary>Available to consumers.</summary>
    Ready,

    /// <summary>Held by a receiver.</summary>
    Locked,

    /// <summary>Set aside. Only a receive by sequence number returns it.</summary>
    Deferred,

    /// <summary>Waiting for its scheduled time.</summary>
    Scheduled,

    /// <summary>On its way to another entity. Nobody can receive or peek it.</summary>
    Transferring,
}

/// <summary>
/// One slot of a <see cref="MessageStore"/>: a message and the values that belong to it in this entity only. The encoded
/// message can be shared with other entities, so whatever changes per entity or per delivery belongs here.
/// </summary>
/// <remarks>
/// A struct in an array, so that storing a message allocates no object. Each field costs memory for every slot, so the expiry time,
/// which most messages do not have, is apart from it: see <see cref="MessageStore.GetExpiryTicks"/>.
/// </remarks>
internal struct StoredMessage
{
    // An EncodedMessage, or a TopicPayload in a subscription, or a SourcedContent around one of them. One field for all, because
    // only messages of topics and forwarded dead letters need the others.
    private object _content;

    /// <summary>The overhead of a record that does not share its message.</summary>
    public const int OwnedOverhead = MemoryOverhead.Record + MemoryOverhead.Message;

    /// <summary>Creates a record for a message that did not come from a topic.</summary>
    public StoredMessage(EncodedMessage message) => _content = message;

    /// <summary>Creates a record for a message of a topic. The record takes over the caller's hold on it.</summary>
    public StoredMessage(TopicPayload payload) => _content = payload;

    // The first check is only faster: a cast to a class that others derive from is a call.
    public readonly EncodedMessage Message => _content.GetType() == typeof(EncodedMessage)
        ? Unsafe.As<EncodedMessage>(_content)
        : Content as EncodedMessage ?? ((TopicPayload)Content).Message;

    /// <summary>The enqueued time in UTC ticks, in whole milliseconds.</summary>
    public long EnqueuedTicks;

    /// <summary>The number of the message in the entity to which it was first sent, or 0 when that is this entity.</summary>
    public long EnqueuedSequenceNumber;

    /// <summary>The number of failed deliveries.</summary>
    public int DeliveryCount;

    /// <summary>
    /// Whether the message was deferred, also while a receiver holds it. It then returns to <see cref="StoredState.Deferred"/>
    /// instead of <see cref="StoredState.Ready"/>.
    /// </summary>
    public bool IsDeferred;

    /// <summary>Whether the message has a time-to-live of its own, and not only that of the entity. A peek shows only the first.</summary>
    public bool HasOwnTimeToLive;

    /// <summary>
    /// Whether <see cref="MessageDeadlines"/> finds the deadline of the message by its place in the store, without a heap. A store
    /// clears it when it adds the message.
    /// </summary>
    public bool HasOrderedDeadline;

    /// <summary>How often the message was forwarded to get here.</summary>
    public byte HopCount;

    /// <summary>The entity from whose dead-letter subqueue the message was forwarded, or null.</summary>
    public string? DeadLetterSource
    {
        readonly get => (_content as SourcedContent)?.Source;
        private set => _content = Wrap(Content, value);
    }

    /// <summary>The values that the message brought from another entity. For a message from a client: the default value.</summary>
    public ForwardedValues Forwarded
    {
        readonly get => new(EnqueuedSequenceNumber, HopCount, DeadLetterSource);
        set => (EnqueuedSequenceNumber, HopCount, DeadLetterSource, _) = value;
    }

    private readonly object Content => _content is SourcedContent sourced ? sourced.Content : _content;

    /// <summary>
    /// Returns a record with another message, or the same one, and with the other values of this one. Both records hold their
    /// messages afterwards, and both count. The caller then releases this one, so forwards get room only for the difference.
    /// </summary>
    public readonly StoredMessage CopyWith(EncodedMessage message, EntitySize size)
    {
        // Nothing is held or counted before the last allocation.
        var copy = this;
        if (Content is TopicPayload payload)
        {
            if (!ReferenceEquals(message, payload.Message))
            {
                AllocationFaults.BeforeAllocation();
                var changed = new TopicPayload(size, message);
                copy._content = Wrap(changed, DeadLetterSource);
                changed.CountAsReplacementOf(payload);
                payload = changed;
            }

            payload.Hold();
            if (payload.MustHoldChunks)
            {
                // This payload holds them too, so they are counted.
                payload.HoldChunks(isReserved: false);
            }

            size.Add(0, MemoryOverhead.Record);
        }
        else
        {
            copy._content = Wrap(message, DeadLetterSource);
            size.AddGrowth(
                message.Length, OwnedOverhead + message.GetChunkOverhead(withChunks: false), growth: message.Length - Message.Length);

            // This record holds the same chunks, so they are counted.
            message.HoldChunks(size.Memory, isReserved: false);
        }

        return copy;
    }

    /// <summary>Lets go of the message when the record is removed or replaced, and stops counting both.</summary>
    /// <returns>The number of bytes in the message.</returns>
    public readonly int Release(EntitySize size)
    {
        // Most messages: in a queue, and in one block.
        if (_content.GetType() == typeof(EncodedMessage))
        {
            var length = Unsafe.As<EncodedMessage>(_content).Bytes.Length;
            size.Release(length, OwnedOverhead);

            return length;
        }

        var message = Message;
        if (Content is TopicPayload payload)
        {
            payload.Release();
            size.Release(0, MemoryOverhead.Record);
        }
        else
        {
            size.Release(message.Length, OwnedOverhead + message.GetChunkOverhead(withChunks: false));
            message.ReleaseChunks(size.Memory);
        }

        return message.Length;
    }

    /// <summary>
    /// What <see cref="Release"/> gives back to the memory budget, for a forward. A payload that other subscriptions hold too is apart
    /// from it, because it goes back only when they let go of it first. The chunks of a large message are in neither: the destination
    /// holds them before the source lets go, so it does not need room for them.
    /// </summary>
    public readonly ForwardingCredit GetForwardingCredit()
    {
        if (Content is not TopicPayload payload)
        {
            return new ForwardingCredit(Message.Bytes.Length + OwnedOverhead);
        }

        return payload.IsShared
            ? new ForwardingCredit(MemoryOverhead.Record, Shared: payload.ChargedBytes)
            : new ForwardingCredit(MemoryOverhead.Record + payload.ChargedBytes);
    }

    /// <summary>Describes the message for a consumer or a peek, without a lock.</summary>
    public readonly OutgoingDelivery ToDelivery(long sequenceNumber, StoredState state, long expiryTicks) => new()
    {
        Message = Message,
        SequenceNumber = sequenceNumber,
        EnqueuedSequenceNumber = EnqueuedSequenceNumber == 0 ? sequenceNumber : EnqueuedSequenceNumber,
        EnqueuedTime = new DateTimeOffset(EnqueuedTicks, TimeSpan.Zero),
        ExpiresAt = expiryTicks == ExpiryTime.Never ? null : new DateTimeOffset(expiryTicks, TimeSpan.Zero),
        DeliveryCount = DeliveryCount,
        DeadLetterSource = DeadLetterSource,
        State = IsDeferred ? MessageState.Deferred : state == StoredState.Scheduled ? MessageState.Scheduled : MessageState.Active,
    };

    private static object Wrap(object content, string? source)
    {
        if (source is null)
        {
            return content;
        }

        AllocationFaults.BeforeAllocation();

        return new SourcedContent(content, source);
    }

    /// <summary>The content of a forwarded dead letter. An object, so that other messages have no field for the source.</summary>
    private sealed record SourcedContent(object Content, string Source);
}
