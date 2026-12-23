namespace Route127.Amqp.Server;

/// <summary>Counts the partly received messages of one connection, for its own limit and for the budget of the server.</summary>
/// <remarks>Used only by the read loop.</remarks>
internal sealed class ConnectionMemory(IMemoryBudget budget)
{
    /// <summary>
    /// The most bytes that the partly received messages of all links can have together. Provisional. The connection is still read
    /// at the limit, because only its own frames can complete a message and make room.
    /// </summary>
    public const int MaxPartialBytes = 8 * 1024 * 1024;

    private long _partialBytes;

    /// <summary>Counts bytes of a partly received message. Returns the limit that they would pass, or null.</summary>
    /// <param name="bytes">The bytes that arrived.</param>
    /// <param name="ignoresBudget">Whether only the limit of the connection applies.</param>
    public MemoryLimit? AddPartial(long bytes, bool ignoresBudget)
    {
        if (bytes > MaxPartialBytes - _partialBytes)
        {
            return MemoryLimit.Connection;
        }

        if (ignoresBudget)
        {
            budget.Add(bytes);
        }
        else if (!budget.TryReserve(bytes))
        {
            return MemoryLimit.Budget;
        }

        _partialBytes += bytes;
        return null;
    }

    public void ReleasePartial(long bytes)
    {
        _partialBytes -= bytes;
        budget.Release(bytes);
    }

    /// <inheritdoc cref="IMemoryBudget.Refuse"/>
    public AmqpErrorInfo Refuse(MemoryLimit limit) => budget.Refuse(limit);
}
