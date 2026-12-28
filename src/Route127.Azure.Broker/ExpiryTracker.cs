using Route127.Memory;

namespace Route127.Azure.Broker;

/// <summary>
/// Deadlines of messages of one entity, in any order. Not thread-safe: every member is called under the entity lock.
/// Times are UTC ticks of the broker clock.
/// </summary>
/// <remarks>
/// <para>
/// The deadlines are in a heap. Removing a message leaves its entry there as a stale one, because finding it would need a
/// search. A stale entry is skipped when it comes first, and all of them are dropped when they exceed half of the heap.
/// </para>
/// <para>
/// <see cref="MessageDeadlines"/> uses it for the messages that do not expire in the order in which they arrived.
/// <see cref="ScheduleTracker"/> uses it for scheduled times, where a message that is no longer scheduled counts as removed.
/// </para>
/// <para>
/// This only finds messages to remove. Whoever delivers a message still has to compare its expiry time with the clock.
/// </para>
/// </remarks>
internal sealed class ExpiryTracker
{
    /// <summary>The number of heap entries up to which stale ones are left alone.</summary>
    public const int MinimumEntries = 64;

    // A heap is not trimmed while it has room for at most four times this many entries, so that a small queue does not allocate its
    // memory again and again. Trimming a larger one keeps room for its current entries only, which can be fewer than this.
    private const int KeptEntries = 256;

    private readonly Func<long, bool> _isStored;

    // The second heap is empty. Dropping the stale entries moves the others into it, so that it needs no new memory.
    private PriorityQueue<long, Deadline> _deadlines = new();
    private PriorityQueue<long, Deadline> _spareDeadlines = new();

    // Never too low. It is too high after the removal of a message whose entry was already taken, and that only makes the next
    // scan come earlier.
    private int _staleCount;

    /// <summary>Creates a tracker without deadlines.</summary>
    /// <param name="isStored">
    /// Whether the entity still has the message with a sequence number, in any state. Called under the entity lock.
    /// </param>
    public ExpiryTracker(Func<long, bool> isStored) => _isStored = isStored;

    /// <summary>The number of heap entries, with the stale ones, for tests.</summary>
    internal int EntryCount => _deadlines.Count;

    /// <summary>The number of heap entries that fit without new memory, for tests.</summary>
    internal int Capacity => _deadlines.Capacity + _spareDeadlines.Capacity;

    /// <summary>Gets the memory for one more deadline, so that <see cref="Add"/> cannot fail.</summary>
    public void Reserve()
    {
        if (_deadlines.Count == _deadlines.Capacity)
        {
            AllocationFaults.BeforeAllocation();
            _deadlines.EnsureCapacity(_deadlines.Count + 1);
        }
    }

    /// <summary>Adds the deadline of a stored message. Does nothing when the message never expires.</summary>
    /// <param name="sequenceNumber">The number of the message, which must not have an entry yet.</param>
    /// <param name="expiryTicks">The result of <see cref="ExpiryTime.Calculate"/>.</param>
    public void Add(long sequenceNumber, long expiryTicks)
    {
        if (expiryTicks != ExpiryTime.Never)
        {
            _deadlines.Enqueue(sequenceNumber, new Deadline(expiryTicks, sequenceNumber));
        }
    }

    /// <summary>
    /// Reports that a message was removed from the entity, for whatever reason. Call it after the removal, once for each
    /// message, also when its deadline was already taken.
    /// </summary>
    /// <param name="expiryTicks">The expiry time with which the message was added.</param>
    public void OnRemoved(long expiryTicks)
    {
        if (expiryTicks != ExpiryTime.Never)
        {
            OnEntryRemoved();
        }
    }

    /// <summary>The same as <see cref="OnRemoved"/>, for a message that is known to have been added with a deadline.</summary>
    public void OnEntryRemoved()
    {
        _staleCount++;
        LimitMemory();
    }

    /// <summary>
    /// Takes the messages whose deadline has passed, the earliest first, and forgets their deadlines. Messages with the same
    /// deadline are in sequence number order.
    /// </summary>
    /// <param name="nowTicks">The current time.</param>
    /// <param name="sequenceNumbers">Receives the numbers. Its length is the most that one call takes.</param>
    /// <returns>How many were taken. When it is less than the maximum, no other message is due.</returns>
    public int TakeDue(long nowTicks, Span<long> sequenceNumbers)
    {
        var count = 0;
        while (count < sequenceNumbers.Length && GetNextTicks() <= nowTicks)
        {
            sequenceNumbers[count++] = _deadlines.Dequeue();
        }

        LimitMemory();
        return count;
    }

    /// <summary>Takes the message that <see cref="GetNext"/> has just returned, and forgets its deadline.</summary>
    public void TakeNext()
    {
        _deadlines.Dequeue();
        LimitMemory();
    }

    /// <summary>Returns the earliest deadline of a stored message, or <see cref="ExpiryTime.Never"/> when there is none.</summary>
    public long GetNextTicks() => GetNext(out _);

    /// <summary>The same as <see cref="GetNextTicks"/>, with the number of the message, or 0 when there is none.</summary>
    public long GetNext(out long sequenceNumber)
    {
        while (_deadlines.TryPeek(out sequenceNumber, out var deadline))
        {
            if (_isStored(sequenceNumber))
            {
                return deadline.Ticks;
            }

            _deadlines.Dequeue();
            _staleCount = Math.Max(_staleCount - 1, 0);
        }

        return ExpiryTime.Never;
    }

    /// <summary>
    /// Keeps at least half of the heap entries current, and gives memory back after a peak. Each scan reads fewer than two
    /// entries for each removal reported since the last one, so on average a message pays for a constant number of them. Without the
    /// memory for that, everything stays as it is until the next change, because the caller is in the middle of one.
    /// </summary>
    private void LimitMemory()
    {
        try
        {
            TrimMemory();
        }
        catch (OutOfMemoryException)
        {
            // Each step changes nothing when it fails, except that this heap can have a part of the entries.
            _spareDeadlines.Clear();
        }
    }

    private void TrimMemory()
    {
        _staleCount = Math.Min(_staleCount, _deadlines.Count);
        if (_deadlines.Count > MinimumEntries && _staleCount > _deadlines.Count / 2)
        {
            AllocationFaults.BeforeAllocation();
            foreach (var (sequenceNumber, deadline) in _deadlines.UnorderedItems)
            {
                if (_isStored(sequenceNumber))
                {
                    _spareDeadlines.Enqueue(sequenceNumber, deadline);
                }
            }

            _deadlines.Clear();
            (_deadlines, _spareDeadlines) = (_spareDeadlines, _deadlines);
            _staleCount = 0;
        }

        var enough = 4 * Math.Max(_deadlines.Count, KeptEntries);
        if (_deadlines.Capacity > enough)
        {
            AllocationFaults.BeforeAllocation();
            _deadlines.TrimExcess();
        }

        if (_spareDeadlines.Capacity > enough)
        {
            AllocationFaults.BeforeAllocation();
            _spareDeadlines.TrimExcess();
        }
    }

    /// <summary>When a message expires. Messages that expire together keep their order.</summary>
    private readonly record struct Deadline(long Ticks, long SequenceNumber) : IComparable<Deadline>
    {
        public int CompareTo(Deadline other) =>
            Ticks != other.Ticks ? Ticks.CompareTo(other.Ticks) : SequenceNumber.CompareTo(other.SequenceNumber);
    }
}
