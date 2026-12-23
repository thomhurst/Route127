using Route127.Memory;

namespace Route127.Amqp.Server;

/// <summary>
/// Limits the partly received messages of all connections that are too large for the limit of a connection, and counts them in the
/// budget of the server.
/// </summary>
/// <remarks>
/// <para>
/// The largest of them can use all of the budget that is free, because it could otherwise never arrive. The others can have a
/// part of the budget together. A message without room is dropped, and its memory is free before another one is judged. Messages
/// that do not fit together therefore never block each other, and never fail together: at least one of them can go on.
/// </para>
/// <para>
/// Thread-safe. The budget is called while the lock is held, and nothing else is.
/// </para>
/// </remarks>
internal sealed class LargeMessages(IMemoryBudget budget)
{
    private readonly Lock _lock = new();
    private readonly HashSet<LargeMessage> _messages = [];
    private long _bytes;

    /// <summary>The most bytes that all messages except the largest can have together.</summary>
    public long MaxOtherBytes { get; } = budget.LimitInBytes / SharedConnectionMemory.BudgetShare;

    /// <summary>What the messages have together. For tests.</summary>
    internal long Bytes
    {
        get
        {
            lock (_lock)
            {
                return _bytes;
            }
        }
    }

    /// <summary>Adds a message that has become large. The budget counts its bytes already, and the message takes them over.</summary>
    public LargeMessage Start(long bytes)
    {
        AllocationFaults.BeforeAllocation();
        var message = new LargeMessage { Bytes = bytes };
        lock (_lock)
        {
            AllocationFaults.BeforeAllocation();
            _messages.Add(message);
            _bytes += bytes;
        }

        return message;
    }

    /// <summary>
    /// Counts further bytes of a message. When they do not fit, it ends the message, gives all of its bytes back and returns the limit.
    /// </summary>
    public MemoryLimit? Add(LargeMessage message, long bytes)
    {
        lock (_lock)
        {
            MemoryLimit limit;
            if (!HasRoom(message, bytes))
            {
                limit = MemoryLimit.Connection;
            }
            else if (!budget.TryReserveMore(bytes))
            {
                limit = MemoryLimit.Budget;
            }
            else
            {
                message.Bytes += bytes;
                _bytes += bytes;
                return null;
            }

            // Under the lock, so that the next message finds the room.
            Remove(message);
            budget.Release(message.Bytes);
            return limit;
        }
    }

    /// <summary>Ends a message.</summary>
    /// <param name="message">The message.</param>
    /// <param name="isReleased">Whether to give its bytes back. Otherwise the caller takes them over.</param>
    public void End(LargeMessage message, bool isReleased)
    {
        lock (_lock)
        {
            Remove(message);
            if (isReleased)
            {
                budget.Release(message.Bytes);
            }
        }
    }

    /// <summary>Gives back bytes that the caller has taken over from a message that has ended.</summary>
    public void Release(long bytes) => budget.Release(bytes);

    private void Remove(LargeMessage message)
    {
        _messages.Remove(message);
        _bytes -= message.Bytes;
    }

    private bool HasRoom(LargeMessage message, long bytes)
    {
        if (bytes <= MaxOtherBytes - _bytes)
        {
            return true;
        }

        // Few, because all but one of them share a part of the budget, and each has at least the size of a block.
        var largest = 0L;
        foreach (var other in _messages)
        {
            largest = Math.Max(largest, other.Bytes);
        }

        return message.Bytes == largest || bytes <= MaxOtherBytes - (_bytes - largest);
    }
}

/// <summary>A message in <see cref="LargeMessages"/>, which guards it with its lock.</summary>
internal sealed class LargeMessage
{
    /// <summary>What the budget counts for it.</summary>
    public long Bytes { get; set; }
}
