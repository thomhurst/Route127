using Route127.Amqp.Server.Links;

namespace Route127.Amqp.Server;

/// <summary>Counts what one connection makes the engine keep, for its own limits and for the budget of the server.</summary>
/// <remarks>Used only by the read loop, except for the unsettled deliveries.</remarks>
internal sealed class ConnectionMemory(SharedConnectionMemory shared)
{
    /// <summary>
    /// The highest value of <see cref="MaxPartialBytes"/>. Room for about 30 messages of 256 KB, the largest that an entity
    /// allows by default.
    /// </summary>
    public const int HighestMaxPartialBytes = 8 * 1024 * 1024;

    /// <summary>
    /// The lowest value of <see cref="MaxPartialBytes"/>, because each message has to fit that is not one of the
    /// <see cref="LargeMessages"/>. The largest of these messages has 1 MB, or 2 MB when it is a request. It is counted
    /// with its chunks and its overhead, because it would otherwise be dropped before it can become a large message. A connection can
    /// also keep this much when <see cref="SharedConnectionMemory"/> is full.
    /// </summary>
    public const int LowestMaxPartialBytes =
        (LinkAttachResult.LargestMaxBlockSize / ChunkBuffer.ChunkSize * (ChunkBuffer.ChunkSize + ChunkBuffer.ChunkOverhead))
        + IncomingLink.PartialOverhead + IncomingLink.MaxTransactionIdLength;

    /// <summary>The part of the budget that the partly received messages of one connection can use: one in this number.</summary>
    public const int PartialBudgetShare = 8;

    private long _partialBytes;

    /// <summary>
    /// The most bytes that the partly received messages of all links can have together. It depends on the budget, because one
    /// client that completes no message could otherwise fill a small one. The connection is still read at the limit, because only
    /// its own frames can complete a message and make room.
    /// </summary>
    public long MaxPartialBytes { get; } = Math.Clamp(shared.LimitInBytes / PartialBudgetShare, LowestMaxPartialBytes, HighestMaxPartialBytes);

    /// <summary>The deliveries to the client that it still has to settle. Only for code that holds the outbox lock.</summary>
    public UnsettledTotal UnsettledOutgoing { get; } = new(shared);

    /// <summary>The deliveries of the client that wait for an outcome. Only for code that holds the outbox lock.</summary>
    public UnsettledTotal UnsettledIncoming { get; } = new(shared);

    /// <summary>Counts bytes of a partly received message. Returns the limit that they would pass, or null.</summary>
    /// <param name="bytes">The bytes that arrived.</param>
    /// <param name="ignoresBudget">Whether only the limit of the connection applies.</param>
    public MemoryLimit? AddPartial(long bytes, bool ignoresBudget)
    {
        var max = shared.IsFull ? LowestMaxPartialBytes : MaxPartialBytes;
        if (bytes > max - _partialBytes)
        {
            return MemoryLimit.Connection;
        }

        if (ignoresBudget)
        {
            shared.Add(bytes);
        }
        else if (!shared.TryReserve(bytes))
        {
            return MemoryLimit.Budget;
        }

        _partialBytes += bytes;
        return null;
    }

    public void ReleasePartial(long bytes)
    {
        _partialBytes -= bytes;
        shared.Release(bytes);
    }

    /// <inheritdoc cref="IMemoryBudget.LimitInBytes"/>
    public long BudgetInBytes => shared.LimitInBytes;

    /// <summary>
    /// Takes a message out of the limit of the connection, because it has become too large for that. It then has the limits of
    /// <see cref="LargeMessages"/>.
    /// </summary>
    /// <param name="bytes">What <see cref="AddPartial"/> has counted for it.</param>
    public LargeMessage StartLarge(long bytes)
    {
        // First, because it can throw when there is no memory. The message then stays a partly received one of the connection.
        var message = shared.LargeMessages.Start(bytes);
        _partialBytes -= bytes;
        shared.Forget(bytes);
        return message;
    }

    /// <inheritdoc cref="LargeMessages.Add"/>
    public MemoryLimit? AddLarge(LargeMessage message, long bytes) => shared.LargeMessages.Add(message, bytes);

    /// <inheritdoc cref="LargeMessages.End"/>
    public void EndLarge(LargeMessage message, bool isReleased) => shared.LargeMessages.End(message, isReleased);

    /// <summary>Gives back the bytes of a large message that has ended without it.</summary>
    public void ReleaseEnded(long bytes) => shared.LargeMessages.Release(bytes);

    /// <inheritdoc cref="IMemoryBudget.Refuse"/>
    public AmqpErrorInfo Refuse(MemoryLimit limit) => shared.Refuse(limit);
}
