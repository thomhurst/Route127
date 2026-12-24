using System.Buffers;

namespace Route127.Amqp.Server;

/// <summary>The outcome of a delivery.</summary>
public enum OutcomeKind : byte
{
    /// <summary>No outcome. The delivery is settled without one, or its state only names a transaction.</summary>
    None,

    /// <summary>The message was processed.</summary>
    Accepted,

    /// <summary>The message is invalid.</summary>
    Rejected,

    /// <summary>The message was not processed.</summary>
    Released,

    /// <summary>The message was not processed and has changes.</summary>
    Modified,

    /// <summary>A transaction was started. <see cref="DeliveryOutcome.TransactionId"/> is its id.</summary>
    Declared,
}

/// <summary>The outcome of a delivery with its details. The spans are valid only during the call that passes it.</summary>
public readonly ref struct DeliveryOutcome
{
    /// <summary>The kind of outcome.</summary>
    public OutcomeKind Kind { get; init; }

    /// <summary>For <see cref="OutcomeKind.Modified"/>: do not deliver the message to this link again.</summary>
    public bool UndeliverableHere { get; init; }

    /// <summary>For <see cref="OutcomeKind.Rejected"/>: the reason, when there is one.</summary>
    public AmqpErrorInfo? Error { get; init; }

    /// <summary>
    /// An encoded AMQP map, or empty: the info of the error for <see cref="OutcomeKind.Rejected"/>, or the message
    /// annotations for <see cref="OutcomeKind.Modified"/>.
    /// </summary>
    public ReadOnlySpan<byte> EncodedInfo { get; init; }

    /// <summary>The transaction that the outcome belongs to, or empty.</summary>
    public ReadOnlySpan<byte> TransactionId { get; init; }

    /// <summary>
    /// Whether the client has settled the delivery together with its outcome, so that no answer can reach it. Only for
    /// <see cref="IOutgoingLink.OnDisposition"/>.
    /// </summary>
    public bool IsSettled { get; init; }
}

/// <summary>
/// A complete message from a client. The spans point into buffers of the engine and are valid only during
/// <see cref="IIncomingLink.OnMessage"/>.
/// </summary>
public readonly ref struct IncomingDelivery
{
    /// <summary>Identifies the delivery in <see cref="IAmqpLink.Settle"/>.</summary>
    public uint DeliveryId { get; init; }

    /// <summary>The AMQP message format. Zero is a normal message.</summary>
    public uint MessageFormat { get; init; }

    /// <summary>Whether the client has already settled the delivery, so that it expects no outcome.</summary>
    public bool Settled { get; init; }

    /// <summary>The client's tag for the delivery.</summary>
    public ReadOnlySpan<byte> DeliveryTag { get; init; }

    /// <summary>The transaction that the message belongs to, or empty.</summary>
    public ReadOnlySpan<byte> TransactionId { get; init; }

    /// <summary>The whole encoded message, already reassembled from its frames. Empty when it is in <see cref="Chunks"/>.</summary>
    public ReadOnlySpan<byte> Payload { get; init; }

    /// <summary>
    /// The whole encoded message when it is larger than <see cref="LinkAttachResult.MaxBlockSize"/>, and otherwise null. Never set for a
    /// link that accepts no such message.
    /// </summary>
    public ReceivedChunks? Chunks { get; init; }

    /// <summary>The number of bytes in the encoded message.</summary>
    public long Length => Chunks?.Content.Length ?? Payload.Length;
}

/// <summary>A large message from a client, in the chunks in which the engine has collected it.</summary>
/// <remarks>
/// The engine never uses the chunks again, so the endpoint can keep them. The <see cref="IMemoryBudget"/> counts them already. Unless
/// the endpoint takes that over, the engine gives it back after <see cref="IIncomingLink.OnMessage"/>.
/// </remarks>
public sealed class ReceivedChunks
{
    private readonly long _countedBytes;

    /// <summary>Creates a message.</summary>
    /// <param name="content">The encoded message.</param>
    /// <param name="countedBytes">What the budget counts for it.</param>
    public ReceivedChunks(in ReadOnlySequence<byte> content, long countedBytes)
    {
        Content = content;
        _countedBytes = countedBytes;
    }

    /// <summary>The whole encoded message.</summary>
    public ReadOnlySequence<byte> Content { get; }

    /// <summary>Whether <see cref="TakeOver"/> was called.</summary>
    public bool IsTakenOver { get; private set; }

    /// <summary>
    /// Returns the bytes that the budget counts for the message. From now on, the caller has to release them. Called at most once, during
    /// <see cref="IIncomingLink.OnMessage"/>.
    /// </summary>
    public long TakeOver()
    {
        if (IsTakenOver)
        {
            throw new InvalidOperationException("The memory of the message was taken over already.");
        }

        IsTakenOver = true;
        return _countedBytes;
    }
}

/// <summary>A message to send to a client. The bytes on the wire are the prefix followed by the payload.</summary>
public readonly ref struct LinkTransfer
{
    /// <summary>Creates a transfer of one message.</summary>
    public LinkTransfer()
    {
    }

    /// <summary>
    /// How many deliveries <see cref="ILinkObserver.OnDelivered"/> counts for this transfer. A response can carry any number of
    /// messages, also none.
    /// </summary>
    public int MessageCount { get; init; } = 1;

    /// <summary>The tag that the client uses to settle the delivery. Copied by the engine.</summary>
    public ReadOnlySpan<byte> DeliveryTag { get; init; }

    /// <summary>The AMQP message format. Zero is a normal message.</summary>
    public uint MessageFormat { get; init; }

    /// <summary>Whether the delivery is sent settled, so that the client gives no outcome.</summary>
    public bool Settled { get; init; }

    /// <summary>
    /// Whether the engine counts the delivery in the memory budget until it is written, because nobody else does. Set it for
    /// an unsettled delivery whose payload the sender does not keep. A settled one always counts.
    /// </summary>
    public bool CountsWhileQueued { get; init; }

    /// <summary>The sections that were rebuilt for this delivery, such as header and annotations. Copied by the engine.</summary>
    public ReadOnlySpan<byte> Prefix { get; init; }

    /// <summary>The unchanged sections. Must never be modified, because the engine refers to it until it is written.</summary>
    public ReadOnlyMemory<byte> Payload { get; init; }

    /// <summary>
    /// What follows <see cref="Payload"/> when a large message is not in one block: this segment and all behind it. Otherwise null.
    /// The same rule applies to its memory.
    /// </summary>
    /// <remarks>A connection queues only one such delivery at a time, and still accepts small ones on other links.</remarks>
    public ReadOnlySequenceSegment<byte>? Rest { get; init; }

    /// <summary>The number of bytes in <see cref="Rest"/>. The sender knows it, and counting would follow every segment.</summary>
    public int RestLength { get; init; }
}
