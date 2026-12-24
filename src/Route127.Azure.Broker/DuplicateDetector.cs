namespace Route127.Azure.Broker;

/// <summary>
/// Finds the messages that a queue or topic has already accepted within its duplicate detection window. Exists only for an
/// entity that requires it.
/// </summary>
/// <remarks>
/// Uses the lock of its entity. A send removes a few expired ids, and the timer removes the rest, so that an entity without
/// traffic gives its memory back. Neither has to be on time, because every lookup compares times.
/// </remarks>
internal sealed class DuplicateDetector
{
    // How many ids are removed before other threads get a turn.
    private const int RemovalGroupSize = 64;

    // Ids expire one by one, at the rate at which they were sent. The timer waits at least this long to take many at once.
    private const long MinimumWaitTicks = TimeSpan.TicksPerSecond;

    // A larger set is not kept for the next batch.
    private const int KeptIds = 4_096;

    private readonly TimeProvider _clock;
    private readonly Lock _lock;
    private readonly MemoryBudget _memory;
    private readonly LockTimer _timer;
    private DedupIndex _ids;
    private TimeSpan _window;

    // The empty set of the last batch. A batch takes it, so that one that runs at the same time creates its own.
    private HashSet<string>? _spareIds;

    /// <summary>Creates a detector that knows no ids.</summary>
    /// <param name="window">How long an id is remembered.</param>
    /// <param name="clock">The broker clock.</param>
    /// <param name="entityLock">The lock of the entity.</param>
    /// <param name="memory">The memory budget of the broker, which the ids are charged to.</param>
    /// <param name="retries">Tries again when there is no memory for the timer. Null is only for tests.</param>
    public DuplicateDetector(TimeSpan window, TimeProvider clock, Lock entityLock, MemoryBudget memory, TimerRetries? retries = null)
    {
        _window = window;
        _clock = clock;
        _lock = entityLock;
        _memory = memory;
        _timer = new LockTimer(clock, RemoveExpired, retries);
        _ids = new DedupIndex(window, memory);
    }

    /// <summary>
    /// Runs after a queue has looked for known ids, without a lock. For tests, which cannot send something at this point otherwise.
    /// </summary>
    internal Action? AfterFind { get; set; }

    /// <summary>The memory charged for the ids. Called without the entity lock.</summary>
    public long SizeInBytes
    {
        get { lock (_lock) { return _ids.SizeInBytes; } }
    }

    /// <summary>
    /// Remembers the ids of messages that are about to be stored, and finds the duplicates among them. Remembers none of them
    /// when it returns an error or when there is no memory. A message without an id is never a duplicate. Called under the entity lock,
    /// when nothing else can refuse the messages. <see cref="FindRepetitions"/> must treat ids in the same way.
    /// </summary>
    /// <param name="items">The messages, in order. A later one can be a duplicate of an earlier one.</param>
    /// <param name="isDuplicate">
    /// One value per message. Receives true for a duplicate. A message whose value is already true is skipped.
    /// </param>
    /// <param name="now">The time in UTC ticks.</param>
    /// <param name="credit">For one forwarded message: its credit after what is reserved for it. Otherwise null.</param>
    /// <param name="isReserved">
    /// Whether the caller has reserved <see cref="GetCharge"/>. It then cannot fail, and the caller releases the part of the
    /// duplicates that it finds. Otherwise each id reserves its own part here.
    /// </param>
    /// <param name="found">How many duplicates it found, also when it returns an error.</param>
    public BrokerError Add(
        ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, long now, ForwardingCredit? credit, bool isReserved, out int found)
    {
        var error = AddIds(items, isDuplicate, now, credit, isReserved, out found);
        RequestRemoval();

        return error;
    }

    /// <summary>
    /// The value for <see cref="Undo"/>. Read it under the same hold of the entity lock as the call of <see cref="Add"/> that follows.
    /// </summary>
    public long NextPosition => _ids.NextPosition;

    /// <summary>
    /// Forgets the ids that were added since <see cref="NextPosition"/> had a value. Needs no memory. Called under the entity lock.
    /// </summary>
    /// <param name="position">The value.</param>
    /// <param name="isReserved">The value for <see cref="Add"/>. If true, what the ids take belongs to the caller again.</param>
    public void Undo(long position, bool isReserved)
    {
        var before = _ids.SizeInBytes;
        _ids.Undo(position);
        if (isReserved)
        {
            _memory.Add(before - _ids.SizeInBytes);
        }
    }

    /// <summary>Returns the bytes that remembering the id of a message takes.</summary>
    public static long GetIdCharge(in SendOptions options) => options.MessageId is { Length: > 0 } id ? DedupIndex.ChargeOf(id) : 0;

    private void RequestRemoval()
    {
        // A set timer rings early enough, because the ids expire in the order in which they were added.
        if (_timer.RequestedTicks == LockTimer.Never && _ids.NextExpiryTicks is { } next)
        {
            _timer.Request(next);
        }
    }

    /// <summary>
    /// Returns the memory for the ids of the messages that are not duplicates. Called without a lock.
    /// </summary>
    public static long GetCharge(ReadOnlySpan<EnqueueItem> items, ReadOnlySpan<bool> isDuplicate)
    {
        var charge = 0L;
        for (var i = 0; i < items.Length; i++)
        {
            if (!isDuplicate[i])
            {
                charge += GetIdCharge(items[i].Options);
            }
        }

        return charge;
    }

    /// <summary>
    /// Finds the messages of a batch that repeat the id of an earlier one in it. They are duplicates whether or not the id is
    /// known, so no room is reserved for them. Called without a lock.
    /// </summary>
    /// <param name="items">The messages, in order.</param>
    /// <param name="isDuplicate">One value per message, all false. Receives true for a repetition.</param>
    public void FindRepetitions(ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate)
    {
        if (items.Length < 2)
        {
            return;
        }

        var ids = Interlocked.Exchange(ref _spareIds, null) ?? new HashSet<string>(StringComparer.Ordinal);
        ids.EnsureCapacity(items.Length);
        for (var i = 0; i < items.Length; i++)
        {
            isDuplicate[i] = items[i].Options.MessageId is { Length: > 0 } id && !ids.Add(id);
        }

        ids.Clear();
        if (ids.Capacity <= KeptIds)
        {
            Volatile.Write(ref _spareIds, ids);
        }
    }

    /// <summary>
    /// Finds the messages whose ids are known already, and changes nothing else. A topic does not evaluate rules for them, and
    /// they are accepted when there is no room for messages. Does not compare the messages with each other. Called under the entity lock.
    /// </summary>
    /// <param name="items">The messages.</param>
    /// <param name="isDuplicate">
    /// One value per message. Receives true for a duplicate. A message whose value is already true is skipped.
    /// </param>
    /// <param name="now">The time in UTC ticks.</param>
    /// <returns>How many duplicates it found.</returns>
    public int Find(ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, long now)
    {
        var found = 0;
        for (var i = 0; i < items.Length; i++)
        {
            if (!isDuplicate[i] && items[i].Options.MessageId is { Length: > 0 } id && _ids.Contains(id, now))
            {
                isDuplicate[i] = true;
                found++;
            }
        }

        return found;
    }

    /// <summary>Changes the window, also for the ids that are known. Called under the entity lock.</summary>
    public void SetWindow(TimeSpan window, long now)
    {
        if (window == _window)
        {
            return;
        }

        _window = window;
        _ids.SetWindow(window, now);
        if (_ids.NextExpiryTicks is { } next && next < _timer.RequestedTicks)
        {
            _timer.Request(next);
        }
    }

    /// <summary>Forgets every id and stops the timer, because the entity is deleted. Called under the entity lock.</summary>
    public void Clear()
    {
        _memory.Release(_ids.SizeInBytes);
        _ids = new DedupIndex(_window, _memory);
        _timer.Request(LockTimer.Never);
    }

    /// <summary>Passes a change to the timer. Every call that can change the ids ends with it, after releasing the entity lock.</summary>
    public void UpdateTimer() => _timer.Apply();

    private BrokerError AddIds(
        ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, long now, ForwardingCredit? credit, bool isReserved, out int found)
    {
        found = 0;
        _ids.RemoveExpired(now, RemovalGroupSize);
        var position = _ids.NextPosition;
        try
        {
            for (var i = 0; i < items.Length; i++)
            {
                if (isDuplicate[i] || items[i].Options.MessageId is not { Length: > 0 } id)
                {
                    continue;
                }

                switch (_ids.Add(id, now, credit, isReserved))
                {
                    case DedupResult.Duplicate:
                        isDuplicate[i] = true;
                        found++;
                        break;

                    case DedupResult.NoRoom:
                        // Forgetting an older id instead would let its duplicate through without anyone noticing.
                        _ids.Undo(position);
                        return _memory.GetRefusal(DedupIndex.ChargeOf(id), credit);
                }
            }
        }
        catch (OutOfMemoryException)
        {
            Undo(position, isReserved);
            throw;
        }

        return default;
    }

    /// <summary>Removes every id whose window has ended. The callback of the timer.</summary>
    private void RemoveExpired()
    {
        bool hasMore;
        do
        {
            var now = _clock.GetUtcNow().UtcTicks;
            lock (_lock)
            {
                hasMore = _ids.RemoveExpired(now, RemovalGroupSize) == RemovalGroupSize;
                if (!hasMore)
                {
                    _timer.Request(_ids.NextExpiryTicks is { } next ? Math.Max(next, now + MinimumWaitTicks) : LockTimer.Never);
                }
            }
        }
        while (hasMore);

        _timer.Apply();
    }
}
