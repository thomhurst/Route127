namespace Route127.Azure.Broker;

/// <summary>The position of one section in the bytes of a message. A length of zero means that the section is absent.</summary>
/// <param name="Offset">The first byte of the section.</param>
/// <param name="Length">The number of bytes.</param>
public readonly record struct SectionRange(int Offset, int Length);

/// <summary>The sections of an encoded message, in their canonical order.</summary>
/// <param name="Header">The header.</param>
/// <param name="MessageAnnotations">The message annotations. Its offset is also right when the section is absent.</param>
/// <param name="Properties">The standard properties.</param>
/// <param name="ApplicationProperties">The properties that the application set.</param>
/// <param name="Body">The body, which can consist of several sections of one kind.</param>
/// <param name="Footer">The footer.</param>
public readonly record struct MessageSections(
    SectionRange Header, SectionRange MessageAnnotations, SectionRange Properties,
    SectionRange ApplicationProperties, SectionRange Body, SectionRange Footer)
{
    /// <summary>The delivery annotations of the sender: everything between the header and the message annotations.</summary>
    /// <remarks>Not a field, because few messages have them and each field makes every stored message larger.</remarks>
    public SectionRange DeliveryAnnotations
    {
        get
        {
            var start = Header.Offset + Header.Length;
            return new SectionRange(start, MessageAnnotations.Offset - start);
        }
    }
}

/// <summary>
/// An encoded message. Immutable, so any thread can read it and many entities can hold the same instance.
/// </summary>
/// <remarks>A large one is a <see cref="ChunkedMessage"/>. That is a class of its own, so that small messages have no field for it.</remarks>
/// <param name="bytes">The encoded message. The instance owns this memory: nothing may modify or pool it afterwards.</param>
/// <param name="sections">Where each section is in <paramref name="bytes"/>.</param>
public class EncodedMessage(ReadOnlyMemory<byte> bytes, MessageSections sections)
{
    /// <summary>
    /// The encoded message, or everything before the body when it has <see cref="Chunks"/>. Never modified after construction.
    /// </summary>
    public ReadOnlyMemory<byte> Bytes { get; } = bytes;

    /// <summary>Where each section is in the message. All sections before the body are in <see cref="Bytes"/>.</summary>
    public MessageSections Sections { get; } = sections;

    /// <summary>The body and the footer when they are not in <see cref="Bytes"/>. Otherwise null.</summary>
    public MessageChunks? Chunks => (this as ChunkedMessage)?.Content;

    /// <summary>The number of bytes in the whole message.</summary>
    public int Length => this is ChunkedMessage { Content: var chunks } ? Bytes.Length + chunks.Length : Bytes.Length;

    /// <summary>
    /// What each record of a large message adds to the size of its entity, beside the message itself. So such a message counts twice in
    /// a queue. In a topic, it counts once, and once more for each subscription that has it. Zero for a message without chunks.
    /// </summary>
    /// <remarks>
    /// Only the size of the entity counts this. Whoever adds it there takes it off the overhead, so that the memory budget does not.
    /// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas
    /// </remarks>
    internal int RecordSize => this is ChunkedMessage ? Length : 0;

    /// <summary>What a record that does not share the message adds to the size of its entity.</summary>
    internal long OwnedSize => (long)Length + RecordSize;

    /// <summary>Returns the same as <see cref="GetChunkOverhead"/>, for a record that counts <see cref="OwnedSize"/>.</summary>
    internal long GetOwnedOverhead(bool withChunks) => GetChunkOverhead(withChunks) - RecordSize;

    /// <summary>
    /// Returns what the chunks add to the overhead of the message. The size of an entity always counts them. The memory budget counts
    /// them only for their first holder, so they are taken off here for all others. Zero for a message without chunks.
    /// </summary>
    /// <param name="withChunks">Whether to count the chunks, because nobody holds them yet.</param>
    internal long GetChunkOverhead(bool withChunks) =>
        this is ChunkedMessage { Content: var chunks } ? (withChunks ? chunks.ChargedBytes : 0) - chunks.Length : 0;

    /// <inheritdoc cref="MessageChunks.ReceivedBytes"/>
    internal long ReceivedBytes => this is ChunkedMessage { Content: var chunks } ? chunks.ReceivedBytes : 0;

    /// <inheritdoc cref="MessageChunks.Hold"/>
    internal void HoldChunks(MemoryBudget memory, bool isReserved)
    {
        if (this is ChunkedMessage { Content: var chunks })
        {
            chunks.Hold(memory, isReserved);
        }
    }

    /// <inheritdoc cref="MessageChunks.Release"/>
    internal void ReleaseChunks(MemoryBudget memory)
    {
        if (this is ChunkedMessage { Content: var chunks })
        {
            chunks.Release(memory);
        }
    }
}

/// <summary>A large message, whose body and footer are in chunks. No array has the whole message.</summary>
/// <param name="bytes">The sections before the body, in one block.</param>
/// <param name="sections">Where each section is in the message. The body starts at the end of <paramref name="bytes"/>.</param>
/// <param name="content">The body and the footer.</param>
public sealed class ChunkedMessage(ReadOnlyMemory<byte> bytes, MessageSections sections, MessageChunks content)
    : EncodedMessage(bytes, sections)
{
    /// <summary>The body and the footer.</summary>
    public MessageChunks Content { get; } = content;
}

/// <summary>The values of a message that the broker acts on, already read from its bytes.</summary>
public readonly record struct SendOptions
{
    /// <summary>The message id that the sender chose, for duplicate detection. Null when the server added one.</summary>
    public string? MessageId { get; init; }

    /// <summary>The session of the message.</summary>
    public string? SessionId { get; init; }

    /// <summary>The partition key.</summary>
    public string? PartitionKey { get; init; }

    /// <summary>The time-to-live that the sender asked for. Null when it set none.</summary>
    public TimeSpan? TimeToLive { get; init; }

    /// <summary>When set, the message is scheduled and becomes active at this time of the broker clock.</summary>
    public DateTimeOffset? ScheduledEnqueueTime { get; init; }
}

/// <summary>One message of a batch.</summary>
/// <param name="Message">The encoded message.</param>
/// <param name="Options">The values that the broker acts on.</param>
public readonly record struct EnqueueItem(EncodedMessage Message, SendOptions Options);

/// <summary>The state of a stored message. The values are those that clients see.</summary>
public enum MessageState
{
    /// <summary>Available, or locked by a receiver.</summary>
    Active = 0,

    /// <summary>Set aside. Only a receive by sequence number returns it.</summary>
    Deferred = 1,

    /// <summary>Waiting for its scheduled time.</summary>
    Scheduled = 2,
}

/// <summary>A message as the broker hands it out: a delivery, a peek result or a message received by sequence number.</summary>
public readonly record struct OutgoingDelivery
{
    /// <summary>The stored message.</summary>
    public required EncodedMessage Message { get; init; }

    /// <summary>The token that settles the message. Empty for receive-and-delete and for peek.</summary>
    public Guid LockToken { get; init; }

    /// <summary>When the lock ends. The default value when there is no lock.</summary>
    public DateTimeOffset LockedUntil { get; init; }

    /// <summary>The number of the message in this entity.</summary>
    public long SequenceNumber { get; init; }

    /// <summary>The number of the message in the entity to which it was first sent.</summary>
    public long EnqueuedSequenceNumber { get; init; }

    /// <summary>When the entity stored the message.</summary>
    public DateTimeOffset EnqueuedTime { get; init; }

    /// <summary>When the message expires. Null when it never does.</summary>
    public DateTimeOffset? ExpiresAt { get; init; }

    /// <summary>
    /// When the message becomes or became active, if it was scheduled. The broker does not set it, because the annotation in
    /// <see cref="Message"/> has the time.
    /// </summary>
    public DateTimeOffset? ScheduledEnqueueTime { get; init; }

    /// <summary>The number of earlier deliveries that failed, so zero for a first delivery.</summary>
    public int DeliveryCount { get; init; }

    /// <summary>The state of the message.</summary>
    public MessageState State { get; init; }

    /// <summary>The entity that dead-lettered the message, or null.</summary>
    public string? DeadLetterSource { get; init; }
}
