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
/// <remarks>A struct in an array, so that storing a message allocates no object. Each field costs memory for every slot.</remarks>
internal struct StoredMessage
{
    public EncodedMessage Message;

    /// <summary>The enqueued time in UTC ticks, in whole milliseconds.</summary>
    public long EnqueuedTicks;

    /// <summary>The number of the message in the entity to which it was first sent, or 0 when that is this entity.</summary>
    public long EnqueuedSequenceNumber;

    /// <summary>The number of failed deliveries.</summary>
    public int DeliveryCount;

    /// <summary>Describes the message for a consumer or a peek, without a lock.</summary>
    public readonly OutgoingDelivery ToDelivery(long sequenceNumber, StoredState state) => new()
    {
        Message = Message,
        SequenceNumber = sequenceNumber,
        EnqueuedSequenceNumber = EnqueuedSequenceNumber == 0 ? sequenceNumber : EnqueuedSequenceNumber,
        EnqueuedTime = new DateTimeOffset(EnqueuedTicks, TimeSpan.Zero),
        DeliveryCount = DeliveryCount,
        State = state switch
        {
            StoredState.Deferred => MessageState.Deferred,
            StoredState.Scheduled => MessageState.Scheduled,
            _ => MessageState.Active,
        },
    };
}
