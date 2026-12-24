namespace Route127.Azure.Broker;

/// <summary>
/// The deadlines of the messages of one entity that can expire. Not thread-safe: every member is called under the entity lock.
/// Times are UTC ticks of the broker clock.
/// </summary>
/// <param name="store">The messages. It also has their expiry times.</param>
/// <remarks>
/// <para>
/// Messages with the time-to-live of the entity nearly always expire in the order in which they arrive. Those that do are only
/// marked in the store with <see cref="StoredMessage.HasOrderedDeadline"/>, and a cursor finds the first one, so their deadlines
/// need no memory here. The cursor only moves forward, so it passes each message once.
/// </para>
/// <para>
/// All others are in the heap of an <see cref="ExpiryTracker"/>: messages with a shorter time-to-live of their own, and those that
/// expire before an earlier message. That happens after the time-to-live of the entity became shorter, after the clock went back,
/// and when two senders read the clock in one order and get the entity lock in the other.
/// </para>
/// </remarks>
internal sealed class MessageDeadlines(MessageStore store)
{
    private readonly ExpiryTracker _others = new(number => store.TryGetState(number, out _));

    // No marked message has a lower number.
    private long _cursor;

    // The deadline of the last message that was marked. Has no meaning while none is marked.
    private long _lastTicks;

    /// <summary>The number of marked messages, for tests.</summary>
    internal long OrderedCount { get; private set; }

    /// <summary>The number of heap entries, with the stale ones, for tests.</summary>
    internal int EntryCount => _others.EntryCount;

    /// <summary>The number of heap entries that fit without new memory, for tests.</summary>
    internal int Capacity => _others.Capacity;

    /// <summary>Gets the memory for a call of <see cref="Add"/> with the same values, so that it cannot fail.</summary>
    public void Reserve(long expiryTicks, bool isOfEntity)
    {
        if (!IsOrdered(expiryTicks, isOfEntity))
        {
            _others.Reserve();
        }
    }

    /// <summary>Adds the deadline of a message. Does nothing when the message never expires.</summary>
    /// <param name="sequenceNumber">The number of the message, which the store has just added at its end.</param>
    /// <param name="expiryTicks">The expiry time that the store has for it.</param>
    /// <param name="isOfEntity">Whether the time-to-live is that of the entity.</param>
    public void Add(long sequenceNumber, long expiryTicks, bool isOfEntity)
    {
        if (expiryTicks == ExpiryTime.Never)
        {
            return;
        }

        if (!IsOrdered(expiryTicks, isOfEntity))
        {
            _others.Add(sequenceNumber, expiryTicks);
            return;
        }

        store[sequenceNumber].HasOrderedDeadline = true;
        _lastTicks = expiryTicks;
        if (OrderedCount++ == 0)
        {
            // Skips the messages before it, which can be many.
            _cursor = sequenceNumber;
        }
    }

    /// <summary>
    /// Reports that a message was removed from the store, for whatever reason. Call it after the removal, once for each message,
    /// also when its deadline was already taken.
    /// </summary>
    /// <param name="expiryTicks">The expiry time with which the message was added.</param>
    /// <param name="wasOrdered">Its <see cref="StoredMessage.HasOrderedDeadline"/> before the removal.</param>
    public void OnRemoved(long expiryTicks, bool wasOrdered)
    {
        if (wasOrdered)
        {
            OrderedCount--;
        }
        else
        {
            _others.OnRemoved(expiryTicks);
        }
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
        while (count < sequenceNumbers.Length && TryGetDue(nowTicks, out var number))
        {
            Take(number);
            sequenceNumbers[count++] = number;
        }

        return count;
    }

    /// <summary>
    /// Finds the message whose deadline passed first, or returns false when none is due. It is found again until <see cref="Take"/>, or
    /// until the store no longer has it.
    /// </summary>
    public bool TryGetDue(long nowTicks, out long sequenceNumber)
    {
        var orderedTicks = FindOrdered(out var ordered);
        var otherTicks = _others.GetNext(out var other);
        sequenceNumber = orderedTicks < otherTicks || (orderedTicks == otherTicks && ordered < other) ? ordered : other;

        return Math.Min(orderedTicks, otherTicks) <= nowTicks;
    }

    /// <summary>Forgets the deadline of the message that <see cref="TryGetDue"/> has just found, and that the store still has.</summary>
    public void Take(long sequenceNumber)
    {
        ref var stored = ref store[sequenceNumber];
        if (stored.HasOrderedDeadline)
        {
            stored.HasOrderedDeadline = false;
            OrderedCount--;
            _cursor = sequenceNumber + 1;
        }
        else
        {
            _others.TakeNext();
        }
    }

    /// <summary>Returns the earliest deadline of a stored message, or <see cref="ExpiryTime.Never"/> when there is none.</summary>
    public long GetNextTicks() => Math.Min(FindOrdered(out _), _others.GetNextTicks());

    // One message with a long time-to-live of its own would send all later ones to the heap, so it goes there itself.
    private bool IsOrdered(long expiryTicks, bool isOfEntity) => isOfEntity && (OrderedCount == 0 || expiryTicks >= _lastTicks);

    /// <summary>Finds the first marked message and returns its deadline, or <see cref="ExpiryTime.Never"/> when there is none.</summary>
    private long FindOrdered(out long sequenceNumber)
    {
        sequenceNumber = 0;
        if (OrderedCount == 0)
        {
            return ExpiryTime.Never;
        }

        while (store.TryFindNext(_cursor, out sequenceNumber))
        {
            _cursor = sequenceNumber;
            if (store[sequenceNumber].HasOrderedDeadline)
            {
                return store.GetExpiryTicks(sequenceNumber);
            }

            _cursor++;
        }

        throw new InvalidOperationException("A message with an ordered deadline is counted, but the store does not have it.");
    }
}
