using Route127.Memory;

namespace Route127.Azure.Broker;

/// <summary>
/// The messages of one entity in sequence number order. Not thread-safe: every member is called under the entity lock.
/// </summary>
/// <param name="size">Counts the messages. Whoever adds one has reserved its size, and the store releases it.</param>
/// <remarks>
/// Only segments that hold a message are kept, in ascending order. Numbers are never reused, so a fixed table from number to
/// segment would grow for as long as one old message stays. Instead, a segment is found by its distance from the first one,
/// which is exact unless a segment between them is gone. Then a binary search over the segments, not the messages, finds it.
/// </remarks>
internal sealed class MessageStore(EntitySize size)
{
    private readonly SegmentList _segments = new();

    // An entity whose messages come and go would otherwise allocate a segment and a block again and again.
    private MessageSegment? _spareSegment;
    private StoredMessage[]? _spareBlock;
    private long[]? _spareExpiryBlock;

    private long _nextNumber = 1;

    // No ready message has a lower number.
    private long _readyCursor = 1;

    /// <summary>The number of messages in any state.</summary>
    public long Count { get; private set; }

    /// <summary>The number of messages that wait for their scheduled time.</summary>
    public long ScheduledCount { get; private set; }

    /// <summary>The number of deferred messages, without those that are locked at the moment.</summary>
    public long DeferredCount { get; private set; }

    /// <summary>The number of ready messages.</summary>
    public long ReadyCount { get; private set; }

    /// <summary>The number of messages on their way to another entity.</summary>
    public long TransferringCount { get; private set; }

    // Whether there was ever a message with chunks.
    private bool _hasChunks;

    /// <summary>The encoded size of all messages, without the overhead of storing them.</summary>
    public long SizeInBytes { get; private set; }

    /// <summary>The number of segments in memory, with the spare one.</summary>
    public int SegmentCount => _segments.Count + (_spareSegment is null ? 0 : 1);

    /// <summary>The number of segments that fit without a new array, for tests.</summary>
    internal int SegmentCapacity => _segments.Capacity;

    /// <summary>The slot of a stored message. Do not keep the reference after the message is removed.</summary>
    /// <exception cref="InvalidOperationException">There is no message with this number.</exception>
    public ref StoredMessage this[long sequenceNumber] => ref GetSegment(sequenceNumber)[SlotOf(sequenceNumber)];

    /// <summary>The number that the next message at the end gets.</summary>
    public long NextNumber => _nextNumber;

    /// <summary>
    /// Gets the memory for one more message at the end, so that adding it cannot fail. Keeps it as the spare segment and blocks.
    /// </summary>
    /// <param name="expires">Whether the message has an expiry time.</param>
    public void Reserve(bool expires = false)
    {
        var last = _segments.Count == 0 ? null : _segments[_segments.Count - 1];
        Reserve(last?.FirstNumber == FirstNumberOf(_nextNumber) ? last : null, _nextNumber, expires);
    }

    /// <summary>The same as <see cref="Reserve(bool)"/>, for <see cref="AddAt"/>.</summary>
    public void ReserveAt(long number, bool expires)
    {
        var position = FindSegment(FirstNumberOf(number));
        Reserve(position < 0 ? null : _segments[position], number, expires);
    }

    /// <param name="segment">The segment of the number, or null when the store does not have it yet.</param>
    /// <param name="number">The number.</param>
    /// <param name="expires">Whether the message has an expiry time.</param>
    private void Reserve(MessageSegment? segment, long number, bool expires)
    {
        if (segment is null)
        {
            _segments.Reserve();
            if (_spareSegment is null)
            {
                AllocationFaults.BeforeAllocation();
                _spareSegment = new MessageSegment();
            }

            segment = _spareSegment;
        }

        if (_spareBlock is null && !segment.HasBlock(SlotOf(number)))
        {
            AllocationFaults.BeforeAllocation();
            _spareBlock = new StoredMessage[MessageSegment.BlockSize];
        }

        if (expires)
        {
            segment.ReserveExpiry(SlotOf(number), ref _spareExpiryBlock);
        }
    }

    /// <summary>Stores a message under the next sequence number and returns that number.</summary>
    public long Add(EncodedMessage message, long enqueuedTicks, StoredState state) =>
        Add(new StoredMessage(message) { EnqueuedTicks = enqueuedTicks }, state);

    /// <summary>Stores a message with its values under the next sequence number and returns that number.</summary>
    /// <param name="message">The message.</param>
    /// <param name="state">Its state.</param>
    /// <param name="expiryTicks">The value for <see cref="GetExpiryTicks"/>.</param>
    public long Add(in StoredMessage message, StoredState state, long expiryTicks = ExpiryTime.Never)
    {
        var number = _nextNumber++;
        var firstNumber = FirstNumberOf(number);
        if (_segments.Count == 0 || _segments[_segments.Count - 1].FirstNumber != firstNumber)
        {
            _segments.Add(CreateSegment(firstNumber));
        }

        Add(_segments[_segments.Count - 1], number, message, state, expiryTicks);

        return number;
    }

    /// <summary>Stores a message under a number from <see cref="SkipNumber"/>, which no message has had.</summary>
    /// <param name="number">The number.</param>
    /// <param name="message">The message.</param>
    /// <param name="state">Its state.</param>
    /// <param name="expiryTicks">The value for <see cref="GetExpiryTicks"/>.</param>
    public void AddAt(long number, in StoredMessage message, StoredState state, long expiryTicks = ExpiryTime.Never)
    {
        var firstNumber = FirstNumberOf(number);
        var position = FindSegment(firstNumber);
        if (position < 0)
        {
            position = ~position;
            _segments.Insert(position, CreateSegment(firstNumber));
        }

        Add(_segments[position], number, message, state, expiryTicks);
    }

    private MessageSegment CreateSegment(long firstNumber)
    {
        var created = _spareSegment ?? new MessageSegment();
        _spareSegment = null;
        created.FirstNumber = firstNumber;

        return created;
    }

    private void Add(MessageSegment segment, long number, in StoredMessage message, StoredState state, long expiryTicks)
    {
        segment.Add(SlotOf(number), message, state, ref _spareBlock);

        // A record from another place can have the mark, and the deadlines of this store did not count it.
        segment[SlotOf(number)].HasOrderedDeadline = false;
        if (expiryTicks != ExpiryTime.Never)
        {
            segment.SetExpiryTicks(SlotOf(number), expiryTicks, ref _spareExpiryBlock);
        }

        var encoded = message.Message;
        SizeInBytes += encoded.Bytes.Length;
        if (encoded.Chunks is { } chunks)
        {
            SizeInBytes += chunks.Length;
            _hasChunks = true;
        }

        Count++;
        CountEntered(state, number);
    }

    /// <summary>
    /// Returns when a message expires, in UTC ticks, or <see cref="ExpiryTime.Never"/>. While the message is scheduled, this does not
    /// include the time-to-live of the entity, which applies when it becomes active.
    /// </summary>
    /// <exception cref="InvalidOperationException">There is no message with this number.</exception>
    public long GetExpiryTicks(long sequenceNumber) => GetSegment(sequenceNumber).GetExpiryTicks(SlotOf(sequenceNumber));

    /// <summary>Uses the next sequence number without a message, and returns that number.</summary>
    public long SkipNumber() => _nextNumber++;

    /// <summary>Removes a message in any state.</summary>
    /// <exception cref="InvalidOperationException">There is no message with this number.</exception>
    public void Remove(long sequenceNumber)
    {
        var segment = GetSegment(sequenceNumber);
        var slot = SlotOf(sequenceNumber);
        var state = GetState(segment, slot);
        ref var stored = ref segment[slot];

        // The only place where one record lets go of its message. ReleaseAll does it for all.
        SizeInBytes -= stored.Release(size);
        RemoveSlot(segment, slot, state);
    }

    /// <summary>
    /// Moves a message to the end under the next sequence number, and returns that number. It stays counted, so this needs no
    /// room in the entity. Cannot fail after <see cref="Reserve(bool)"/>.
    /// </summary>
    /// <exception cref="InvalidOperationException">There is no message with this number.</exception>
    public long MoveToEnd(long sequenceNumber, long enqueuedTicks, long expiryTicks, StoredState state)
    {
        var segment = GetSegment(sequenceNumber);
        var slot = SlotOf(sequenceNumber);
        var previousState = GetState(segment, slot);
        var record = segment[slot];
        record.EnqueuedTicks = enqueuedTicks;

        // The new one first, because removing the old one can change which spare segment and blocks there are.
        var moved = Add(record, state, expiryTicks);
        SizeInBytes -= record.Message.Length;
        RemoveSlot(segment, slot, previousState);

        return moved;
    }

    /// <summary>Lets go of all messages. The store must not be used afterwards.</summary>
    /// <param name="isShared">Whether these are messages of a topic, which other subscriptions can share.</param>
    public void ReleaseAll(bool isShared)
    {
        if (!isShared && !_hasChunks)
        {
            // Without a look at each message.
            size.Release(SizeInBytes, Count * StoredMessage.OwnedOverhead);
            return;
        }

        for (var i = 0; i < _segments.Count; i++)
        {
            var segment = _segments[i];
            for (var slot = segment.FindOccupied(0); slot >= 0;
                slot = slot + 1 < MessageSegment.SlotCount ? segment.FindOccupied(slot + 1) : -1)
            {
                segment[slot].Release(size);
            }
        }
    }

    /// <summary>Replaces the encoded message and keeps the other values.</summary>
    /// <exception cref="InvalidOperationException">There is no message with this number.</exception>
    public void Replace(long sequenceNumber, EncodedMessage message) =>
        Replace(sequenceNumber, this[sequenceNumber].CopyWith(message, size));

    /// <summary>Replaces the record of a message with one from <see cref="StoredMessage.CopyWith"/>. Needs no memory.</summary>
    /// <exception cref="InvalidOperationException">There is no message with this number.</exception>
    public void Replace(long sequenceNumber, in StoredMessage changed)
    {
        ref var stored = ref this[sequenceNumber];
        var previous = stored;
        stored = changed;
        SizeInBytes += changed.Message.Length - previous.Message.Length;
        previous.Release(size);
    }

    /// <summary>Changes the state of a message. A message that becomes ready again is back at its original position.</summary>
    /// <exception cref="InvalidOperationException">There is no message with this number.</exception>
    public void SetState(long sequenceNumber, StoredState state)
    {
        var segment = GetSegment(sequenceNumber);
        var slot = SlotOf(sequenceNumber);
        var previous = GetState(segment, slot);
        if (previous == state)
        {
            return;
        }

        segment.ChangeState(slot, previous, state);
        CountLeft(previous);
        CountEntered(state, sequenceNumber);
    }

    /// <summary>Returns the state of a message, or false when there is no message with this number.</summary>
    public bool TryGetState(long sequenceNumber, out StoredState state)
    {
        state = default;
        if (sequenceNumber < 1)
        {
            return false;
        }

        var position = FindSegment(FirstNumberOf(sequenceNumber));
        return position >= 0 && _segments[position].TryGetState(SlotOf(sequenceNumber), out state);
    }

    /// <summary>Finds the ready message with the lowest number. Does not scan when there is none.</summary>
    public bool TryFindReady(out long sequenceNumber)
    {
        sequenceNumber = 0;
        if (ReadyCount == 0)
        {
            return false;
        }

        if (!TryFindReadyFrom(_readyCursor, out sequenceNumber))
        {
            throw new InvalidOperationException("The store counts a ready message that is not there.");
        }

        _readyCursor = sequenceNumber;

        return true;
    }

    /// <summary>Finds the ready message with the lowest number that is not below a given one.</summary>
    public bool TryFindReady(long fromSequenceNumber, out long sequenceNumber) =>
        fromSequenceNumber <= _readyCursor ? TryFindReady(out sequenceNumber) : TryFindReadyFrom(fromSequenceNumber, out sequenceNumber);

    /// <summary>Finds the message with the lowest number that is not below a given one, in any state.</summary>
    public bool TryFindNext(long fromSequenceNumber, out long sequenceNumber)
    {
        sequenceNumber = 0;
        var from = Math.Max(fromSequenceNumber, 1);
        if (from >= _nextNumber)
        {
            return false;
        }

        var position = FindSegment(FirstNumberOf(from));
        var slot = position < 0 ? 0 : SlotOf(from);

        // Every segment holds a message, so this looks at two of them at most.
        for (position = position < 0 ? ~position : position; position < _segments.Count; position++, slot = 0)
        {
            var found = _segments[position].FindOccupied(slot);
            if (found >= 0)
            {
                sequenceNumber = _segments[position].FirstNumber + found;
                return true;
            }
        }

        return false;
    }

    private bool TryFindReadyFrom(long fromSequenceNumber, out long sequenceNumber)
    {
        var position = FindSegment(FirstNumberOf(fromSequenceNumber));
        var slot = position < 0 ? 0 : SlotOf(fromSequenceNumber);
        for (position = position < 0 ? ~position : position; position < _segments.Count; position++, slot = 0)
        {
            var segment = _segments[position];
            var found = segment.ReadyCount == 0 ? -1 : segment.FindReady(slot);
            if (found >= 0)
            {
                sequenceNumber = segment.FirstNumber + found;
                return true;
            }
        }

        sequenceNumber = 0;
        return false;
    }

    /// <summary>Removes a record whose message was released or is kept by the caller.</summary>
    private void RemoveSlot(MessageSegment segment, int slot, StoredState state)
    {
        Count--;
        CountLeft(state);
        segment.Remove(slot, state, ref _spareBlock, ref _spareExpiryBlock);
        if (segment.Count == 0)
        {
            _segments.RemoveAt(FindSegment(segment.FirstNumber));
            _spareSegment ??= segment;
        }
    }

    private static int SlotOf(long sequenceNumber) => (int)((sequenceNumber - 1) % MessageSegment.SlotCount);

    private static long FirstNumberOf(long sequenceNumber) => sequenceNumber - SlotOf(sequenceNumber);

    private static StoredState GetState(MessageSegment segment, int slot) =>
        segment.TryGetState(slot, out var state) ? state : throw CreateNotFoundException();

    private static InvalidOperationException CreateNotFoundException() => new("The store has no message with this number.");

    private void CountEntered(StoredState state, long sequenceNumber)
    {
        if (state == StoredState.Ready)
        {
            AddReady(sequenceNumber);
        }
        else if (state == StoredState.Scheduled)
        {
            ScheduledCount++;
        }
        else if (state == StoredState.Deferred)
        {
            DeferredCount++;
        }
        else if (state == StoredState.Transferring)
        {
            TransferringCount++;
        }
    }

    private void CountLeft(StoredState state)
    {
        if (state == StoredState.Ready)
        {
            ReadyCount--;
        }
        else if (state == StoredState.Scheduled)
        {
            ScheduledCount--;
        }
        else if (state == StoredState.Deferred)
        {
            DeferredCount--;
        }
        else if (state == StoredState.Transferring)
        {
            TransferringCount--;
        }
    }

    private void AddReady(long sequenceNumber)
    {
        // Without another ready message, skip everything below this one.
        if (ReadyCount++ == 0 || sequenceNumber < _readyCursor)
        {
            _readyCursor = sequenceNumber;
        }
    }

    private MessageSegment GetSegment(long sequenceNumber)
    {
        var position = FindSegment(FirstNumberOf(sequenceNumber));
        return position >= 0 ? _segments[position] : throw CreateNotFoundException();
    }

    /// <summary>
    /// Returns the position of the segment that starts at a number. When there is none, returns the complement of the position
    /// of the next segment.
    /// </summary>
    private int FindSegment(long firstNumber)
    {
        if (_segments.Count == 0 || firstNumber < _segments[0].FirstNumber)
        {
            return ~0;
        }

        // A missing segment only moves later ones towards the start, so the position is never higher than the distance.
        var distance = (firstNumber - _segments[0].FirstNumber) / MessageSegment.SlotCount;
        var low = 0;
        var high = (int)Math.Min(distance, _segments.Count - 1);
        var position = high;
        while (low <= high)
        {
            var candidate = _segments[position].FirstNumber;
            if (candidate == firstNumber)
            {
                return position;
            }

            if (candidate < firstNumber)
            {
                low = position + 1;
            }
            else
            {
                high = position - 1;
            }

            position = low + ((high - low) / 2);
        }

        return ~low;
    }
}
