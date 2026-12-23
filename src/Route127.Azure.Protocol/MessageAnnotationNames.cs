using Route127.Amqp;

namespace Route127.Azure.Protocol;

/// <summary>The keys of the annotations that Service Bus defines.</summary>
/// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-amqp-protocol-guide#message-annotations</remarks>
internal static class MessageAnnotationNames
{
    public static ReadOnlySpan<byte> SequenceNumber => "x-opt-sequence-number"u8;

    public static ReadOnlySpan<byte> EnqueueSequenceNumber => "x-opt-enqueue-sequence-number"u8;

    public static ReadOnlySpan<byte> EnqueuedTime => "x-opt-enqueued-time"u8;

    public static ReadOnlySpan<byte> LockedUntil => "x-opt-locked-until"u8;

    public static ReadOnlySpan<byte> MessageState => "x-opt-message-state"u8;

    public static ReadOnlySpan<byte> DeadLetterSource => "x-opt-deadletter-source"u8;

    public static ReadOnlySpan<byte> PartitionKey => "x-opt-partition-key"u8;

    public static ReadOnlySpan<byte> ViaPartitionKey => "x-opt-via-partition-key"u8;

    public static ReadOnlySpan<byte> ScheduledEnqueueTime => "x-opt-scheduled-enqueue-time"u8;

    /// <summary>The lock token, as a delivery annotation. A key with this name is not a message annotation.</summary>
    public static ReadOnlySpan<byte> LockToken => "x-opt-lock-token"u8;

    /// <summary>The number of a partition. Route127 has no partitions, so it never writes this.</summary>
    public static ReadOnlySpan<byte> PartitionId => "x-opt-partition-id"u8;

    /// <summary>Whether only the broker may set the message annotation, so that a value from a sender is dropped.</summary>
    /// <param name="encodedKey">The encoded key of the annotation.</param>
    public static bool IsBrokerOwned(ReadOnlySpan<byte> encodedKey)
    {
        var key = ReadKey(encodedKey);
        return key.StartsWith("x-opt-"u8)
            && (key.SequenceEqual(SequenceNumber)
                || key.SequenceEqual(EnqueueSequenceNumber)
                || key.SequenceEqual(EnqueuedTime)
                || key.SequenceEqual(LockedUntil)
                || key.SequenceEqual(MessageState)
                || key.SequenceEqual(DeadLetterSource)
                || key.SequenceEqual(PartitionId));
    }

    /// <summary>Whether only the broker may set the delivery annotation, so that a value from a sender is dropped.</summary>
    /// <remarks>
    /// The lock token is the only one that the SDKs read, for example
    /// https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_common/message.py#L1171-L1173
    /// </remarks>
    /// <param name="encodedKey">The encoded key of the annotation.</param>
    public static bool IsBrokerOwnedForDelivery(ReadOnlySpan<byte> encodedKey) => ReadKey(encodedKey).SequenceEqual(LockToken);

    /// <summary>Returns the text of a key, or empty when it is not text.</summary>
    private static ReadOnlySpan<byte> ReadKey(ReadOnlySpan<byte> encodedKey)
    {
        var reader = new AmqpReader(encodedKey);
        return reader.PeekType() is AmqpType.Symbol or AmqpType.String ? reader.ReadUtf8() : default;
    }
}
