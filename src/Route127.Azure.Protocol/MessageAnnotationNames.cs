using Route127.Amqp;

namespace Route127.Azure.Protocol;

/// <summary>The keys of the message annotations that Service Bus defines.</summary>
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

    /// <summary>The number of a partition. Route127 has no partitions, so it never writes this.</summary>
    public static ReadOnlySpan<byte> PartitionId => "x-opt-partition-id"u8;

    /// <summary>Whether only the broker may set the annotation, so that a value from a sender is dropped.</summary>
    /// <param name="encodedKey">The encoded key of the annotation.</param>
    public static bool IsBrokerOwned(ReadOnlySpan<byte> encodedKey)
    {
        var reader = new AmqpReader(encodedKey);
        if (reader.PeekType() is not (AmqpType.Symbol or AmqpType.String))
        {
            return false;
        }

        var key = reader.ReadUtf8();
        return key.StartsWith("x-opt-"u8)
            && (key.SequenceEqual(SequenceNumber)
                || key.SequenceEqual(EnqueueSequenceNumber)
                || key.SequenceEqual(EnqueuedTime)
                || key.SequenceEqual(LockedUntil)
                || key.SequenceEqual(MessageState)
                || key.SequenceEqual(DeadLetterSource)
                || key.SequenceEqual(PartitionId));
    }
}
