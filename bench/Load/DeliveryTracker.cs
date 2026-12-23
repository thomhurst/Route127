using System.Collections.Concurrent;

namespace Route127.Bench.Load;

/// <summary>One send operation, which carries one or more messages.</summary>
/// <param name="intended">When the operation was meant to start.</param>
internal sealed class SendOperation(long intended, int messages)
{
    private int _remaining = messages;

    public long Intended { get; } = intended;

    /// <summary>Returns true for the last message of the operation.</summary>
    public bool CompleteMessage() => Interlocked.Decrement(ref _remaining) == 0;
}

/// <summary>
/// Checks that every accepted message arrives exactly once at every destination. It remembers only the messages that
/// are still under way, so its memory does not grow with the length of a run.
/// </summary>
internal sealed class DeliveryTracker
{
    private const int NotAccepted = 1 << 30;

    private readonly ConcurrentDictionary<long, Entry> _underWay = new();
    private readonly int _destinations;
    private int _underWayCount;
    private long _duplicates;
    private long _received;

    public DeliveryTracker(int destinations)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(destinations);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(destinations, 30);
        _destinations = destinations;
    }

    /// <summary>The number of messages that were sent and have not arrived everywhere.</summary>
    /// <remarks>
    /// Read for every measured message. The count of the dictionary would take all its locks each time, and it has more of them
    /// the more messages are under way. That made the tool the limit with 64 clients.
    /// </remarks>
    public int UnderWay => Volatile.Read(ref _underWayCount);

    /// <summary>Counts every arrival at a destination that already had the message.</summary>
    public long Duplicates => Interlocked.Read(ref _duplicates);

    /// <summary>Counts every first arrival at a destination.</summary>
    public long Received => Interlocked.Read(ref _received);

    /// <summary>Call this before sending, because a message can arrive before its send returns.</summary>
    public void Sending(long sequence, SendOperation operation)
    {
        // Counted first, so that the count is never below zero.
        Interlocked.Increment(ref _underWayCount);
        _underWay[sequence] = new Entry(operation, NotAccepted | ((1 << _destinations) - 1));
    }

    public void Accepted(long sequence)
    {
        if (_underWay.TryGetValue(sequence, out var entry))
        {
            entry.Clear(NotAccepted);
            if (entry.IsComplete)
            {
                Remove(sequence);
            }
        }
    }

    /// <summary>Returns the operation when the message has now arrived at all its destinations. Otherwise null.</summary>
    public SendOperation? Arrived(long sequence, int destination)
    {
        if (!_underWay.TryGetValue(sequence, out var entry) || !entry.Clear(1 << destination))
        {
            Interlocked.Increment(ref _duplicates);
            return null;
        }

        Interlocked.Increment(ref _received);
        if (entry.IsComplete)
        {
            Remove(sequence);
        }

        return entry.HasArrivedEverywhere && entry.ClaimArrival() ? entry.Operation : null;
    }

    /// <summary>The acceptance and the last arrival can both see a complete message. Only one of them removes it.</summary>
    private void Remove(long sequence)
    {
        if (_underWay.TryRemove(sequence, out _))
        {
            Interlocked.Decrement(ref _underWayCount);
        }
    }

    private sealed class Entry(SendOperation operation, int pending)
    {
        private int _pending = pending;
        private int _arrivalClaimed;

        public SendOperation Operation { get; } = operation;

        public bool IsComplete => Volatile.Read(ref _pending) == 0;

        public bool HasArrivedEverywhere => (Volatile.Read(ref _pending) & ~NotAccepted) == 0;

        /// <summary>Returns false when the flag was clear already.</summary>
        public bool Clear(int flag) => (Interlocked.And(ref _pending, ~flag) & flag) != 0;

        /// <summary>Two destinations can both see that they were the last. Only one of them may act on it.</summary>
        public bool ClaimArrival() => Interlocked.Exchange(ref _arrivalClaimed, 1) == 0;
    }
}
