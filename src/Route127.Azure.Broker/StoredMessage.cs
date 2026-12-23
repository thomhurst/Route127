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
    // An EncodedMessage, or a TopicPayload in a subscription. One field for both, because only messages of topics need the second.
    private object _content;

    /// <summary>The overhead of a record that does not share its message.</summary>
    public const int OwnedOverhead = MemoryOverhead.Record + MemoryOverhead.Message;

    /// <summary>Creates a record for a message that did not come from a topic.</summary>
    public StoredMessage(EncodedMessage message) => _content = message;

    /// <summary>Creates a record for a message of a topic. The record takes over the caller's hold on it.</summary>
    public StoredMessage(TopicPayload payload) => _content = payload;

    public readonly EncodedMessage Message => _content as EncodedMessage ?? ((TopicPayload)_content).Message;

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
    /// Returns a record with another message, or the same one, and with the other values of this one. Both records hold their
    /// messages afterwards, and both count.
    /// </summary>
    public readonly StoredMessage CopyWith(EncodedMessage message, EntitySize size)
    {
        var copy = this;
        if (_content is TopicPayload payload)
        {
            copy._content = payload.HoldFor(message);
            size.Add(0, MemoryOverhead.Record);
        }
        else
        {
            copy._content = message;
            size.Add(message.Bytes.Length, OwnedOverhead);
        }

        return copy;
    }

    /// <summary>Lets go of the message when the record is removed or replaced, and stops counting both.</summary>
    public readonly void Release(EntitySize size)
    {
        if (_content is TopicPayload payload)
        {
            payload.Release();
            size.Release(0, MemoryOverhead.Record);
        }
        else
        {
            size.Release(Message.Bytes.Length, OwnedOverhead);
        }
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
        State = IsDeferred ? MessageState.Deferred : state == StoredState.Scheduled ? MessageState.Scheduled : MessageState.Active,
    };
}
