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
    /// The lowest value of <see cref="MaxPartialBytes"/>, because each message has to fit. The largest that an entity can allow
    /// has 1 MB. A connection can also keep this much when <see cref="SharedConnectionMemory"/> is full.
    /// </summary>
    public const int LowestMaxPartialBytes = 2 * 1024 * 1024;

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

    /// <inheritdoc cref="IMemoryBudget.Refuse"/>
    public AmqpErrorInfo Refuse(MemoryLimit limit) => shared.Refuse(limit);
}
