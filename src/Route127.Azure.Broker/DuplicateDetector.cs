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
    /// <summary>
    /// The most memory that the ids of one entity can use. Provisional: https://github.com/thomhurst/Route127/issues/24 replaces
    /// it with the memory budget of the broker.
    /// </summary>
    public const long MaximumBytes = 64 * 1024 * 1024;

    // How many ids are removed before other threads get a turn.
    private const int RemovalGroupSize = 64;

    // Ids expire one by one, at the rate at which they were sent. The timer waits at least this long to take many at once.
    private const long MinimumWaitTicks = TimeSpan.TicksPerSecond;

    private readonly string _path;
    private readonly TimeProvider _clock;
    private readonly Lock _lock;
    private readonly long _maximumBytes;
    private readonly LockTimer _timer;
    private DedupIndex _ids;
    private TimeSpan _window;

    /// <summary>Creates a detector that knows no ids.</summary>
    /// <param name="path">The path of the entity, for errors.</param>
    /// <param name="window">How long an id is remembered.</param>
    /// <param name="clock">The broker clock.</param>
    /// <param name="entityLock">The lock of the entity.</param>
    /// <param name="maximumBytes">The most memory that the ids can use.</param>
    public DuplicateDetector(string path, TimeSpan window, TimeProvider clock, Lock entityLock, long maximumBytes = MaximumBytes)
    {
        _path = path;
        _window = window;
        _clock = clock;
        _lock = entityLock;
        _maximumBytes = maximumBytes;
        _timer = new LockTimer(clock, RemoveExpired);
        _ids = new DedupIndex(window, maximumBytes);
    }

    /// <summary>The memory charged for the ids. Called without the entity lock.</summary>
    public long SizeInBytes
    {
        get { lock (_lock) { return _ids.SizeInBytes; } }
    }

    /// <summary>
    /// Remembers the ids of messages that are about to be stored, and finds the duplicates among them. Remembers none of them
    /// when it returns an error. A message without an id is never a duplicate. Called under the entity lock, when nothing else
    /// can refuse the messages. <see cref="TopicPublisher"/> also compares the messages of a batch with each other, and must
    /// treat ids in the same way.
    /// </summary>
    /// <param name="items">The messages, in order. A later one can be a duplicate of an earlier one.</param>
    /// <param name="isDuplicate">
    /// One value per message. Receives true for a duplicate. A message whose value is already true is skipped.
    /// </param>
    /// <param name="now">The time in UTC ticks.</param>
    public BrokerError Add(ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, long now)
    {
        var error = AddIds(items, isDuplicate, now);

        // A set timer rings early enough, because the ids expire in the order in which they were added.
        if (_timer.RequestedTicks == LockTimer.Never && _ids.NextExpiryTicks is { } next)
        {
            _timer.Request(next);
        }

        return error;
    }

    /// <summary>
    /// Finds the messages whose ids are known already, and changes nothing else. For a topic, which does not evaluate rules for
    /// them. Does not compare the messages with each other. Called under the entity lock.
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
        _ids = new DedupIndex(_window, _maximumBytes);
        _timer.Request(LockTimer.Never);
    }

    /// <summary>Passes a change to the timer. Every call that can change the ids ends with it, after releasing the entity lock.</summary>
    public void UpdateTimer() => _timer.Apply();

    private BrokerError AddIds(ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, long now)
    {
        _ids.RemoveExpired(now, RemovalGroupSize);
        var position = _ids.NextPosition;
        for (var i = 0; i < items.Length; i++)
        {
            if (isDuplicate[i] || items[i].Options.MessageId is not { Length: > 0 } id)
            {
                continue;
            }

            switch (_ids.Add(id, now))
            {
                case DedupResult.Duplicate:
                    isDuplicate[i] = true;
                    break;

                case DedupResult.NoRoom:
                    // Forgetting an older id instead would let its duplicate through without anyone noticing.
                    _ids.Undo(position);
                    return new BrokerError(
                        BrokerErrorCode.ServerBusy,
                        $"The duplicate detection history of '{_path}' is full. It has room again when message ids leave the "
                        + "time window, or when the window is made shorter.");
            }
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
