namespace Route127.Azure.Broker;

/// <summary>A message that expired and is on its way to the dead-letter subqueue. No consumer can receive it meanwhile.</summary>
/// <param name="SequenceNumber">Its number in the entity that it leaves.</param>
/// <param name="Message">The message.</param>
internal readonly record struct ExpiredMessage(long SequenceNumber, EncodedMessage Message);

/// <summary>
/// Removes the expired messages of a queue or subscription. Shares the lock of its entity, which calls the members that say so
/// while it holds that lock.
/// </summary>
/// <remarks>
/// It only clears up. The guarantee that no expired message is delivered comes from the entity, which compares the expiry time of
/// every message with the clock before it offers the message. The timer runs only while somebody listens to the entity.
/// </remarks>
internal sealed class MessageExpiry
{
    /// <summary>How many messages expire before other threads get a turn.</summary>
    public const int GroupSize = 256;

    private readonly MessageEntity _entity;
    private readonly LockTimer _timer;
    private readonly IExpiryObserver? _observer;
    private MessageDeadlines _deadlines;

    // The expired messages that the observer does not know yet.
    private int _unreported;

    // The messages that expired without being dead-lettered, for the log. Changed under the lock, and taken without it.
    private int _removed;

    // Dead-lettering rewrites a message, so it happens after the lock.
    private List<ExpiredMessage>? _setAside;
    private bool _isDispatchStopped;

    // Whether one of the two fields above has something. Written under the lock and read without it: the thread that wrote it
    // sees it, and any other thread has nothing to do.
    private volatile bool _hasFollowUp;

    public MessageExpiry(MessageEntity entity, MessageStore store, TimeProvider clock, IExpiryObserver? observer, TimerRetries retries)
    {
        _entity = entity;
        _observer = observer;
        _timer = new LockTimer(clock, OnRing, retries);
        _deadlines = new MessageDeadlines(store);
    }

    /// <summary>The number of heap entries, with the stale ones, and of those that fit without new memory, for tests.</summary>
    internal (int Entries, int Capacity) Counts => (_deadlines.EntryCount, _deadlines.Capacity);

    /// <summary>The number of deadlines that are not in the heap, for tests.</summary>
    internal long OrderedCount => _deadlines.OrderedCount;

    /// <summary>Whether a dispatch stopped early and <see cref="Complete"/> still has to continue it. Read under the lock.</summary>
    public bool IsDispatchStopped => _isDispatchStopped;

    /// <summary>
    /// Gets the memory for a call of <see cref="Add"/> with the same values, so that it cannot fail. Called under the lock.
    /// </summary>
    public void Reserve(long expiryTicks, bool isOfEntity) => _deadlines.Reserve(expiryTicks, isOfEntity);

    /// <summary>Adds a message that has a deadline, and that the store has just added at its end. Called under the lock.</summary>
    /// <param name="number">Its number.</param>
    /// <param name="expiryTicks">Its deadline.</param>
    /// <param name="isOfEntity">Whether its time-to-live is that of the entity.</param>
    public void Add(long number, long expiryTicks, bool isOfEntity)
    {
        _deadlines.Add(number, expiryTicks, isOfEntity);
        if (expiryTicks < _timer.RequestedTicks && _entity.IsListenedTo)
        {
            _timer.Request(expiryTicks);
        }
    }

    /// <summary>Reports that a message with a deadline was removed from the store. Called under the lock.</summary>
    public void OnRemoved(long expiryTicks, bool wasOrdered)
    {
        _deadlines.OnRemoved(expiryTicks, wasOrdered);
        if (_timer.RequestedTicks != LockTimer.Never && _deadlines.GetNextTicks() == ExpiryTime.Never)
        {
            _timer.Request(LockTimer.Never);
        }
    }

    /// <summary>Counts a message that expired. <see cref="Complete"/> reports it. Called under the lock.</summary>
    public void OnExpired()
    {
        if (_observer is not null)
        {
            Interlocked.Increment(ref _unreported);
        }
    }

    /// <summary>Gets the memory for calls to <see cref="SetAside"/>, so that they cannot fail. Called under the lock.</summary>
    public void ReserveSetAside(int count) => Room.Ensure(ref _setAside, count);

    /// <summary>Leaves a message that nobody can receive any more to <see cref="Complete"/>. Called under the lock.</summary>
    public void SetAside(in ExpiredMessage message)
    {
        ReserveSetAside(1);
        _setAside!.Add(message);
        _hasFollowUp = true;
    }

    /// <summary>Reports that an expired message was removed. Called under the lock.</summary>
    public void OnExpiredRemoved() => Interlocked.Increment(ref _removed);

    /// <summary>
    /// Reports that a dispatch stopped early because it met <see cref="GroupSize"/> expired messages. <see cref="Complete"/>
    /// continues it. Called under the lock.
    /// </summary>
    public void OnDispatchStopped() => _isDispatchStopped = _hasFollowUp = true;

    /// <summary>Turns the timer off after the last listener has gone. Called under the lock.</summary>
    public void StopTimer()
    {
        if (_timer.RequestedTicks != LockTimer.Never)
        {
            _timer.Request(LockTimer.Never);
        }
    }

    /// <summary>Forgets every message and turns the timer off, because the entity is deleted. Called under the lock.</summary>
    /// <param name="store">The new, empty store of the entity.</param>
    public void Clear(MessageStore store)
    {
        _deadlines = new MessageDeadlines(store);
        _setAside = null;
        _isDispatchStopped = _hasFollowUp = false;
        StopTimer();
    }

    /// <summary>Passes a change to the timer. Called without a lock.</summary>
    public void UpdateTimer() => _timer.Apply();

    /// <summary>Does what the last operation left for after the lock. Called without a lock, at the end of every operation.</summary>
    public void Complete()
    {
        if (_hasFollowUp)
        {
            Expire(always: false, isRing: false);
        }

        _timer.Apply();
        if (Volatile.Read(ref _unreported) > 0 && Interlocked.Exchange(ref _unreported, 0) is > 0 and var count)
        {
            _observer!.OnExpired(_entity.Path, count);
        }

        if (Volatile.Read(ref _removed) != 0 && Interlocked.Exchange(ref _removed, 0) is > 0 and var removed)
        {
            _entity.LogExpiredRemoved(removed);
        }
    }

    /// <summary>
    /// Expires everything that is due, also when nobody listens. Called without a lock. Returns whether a message expired. Without memory
    /// for all of it, the rest follows later: a message that is due is never delivered, so the caller can go on.
    /// </summary>
    public bool ExpireDue()
    {
        var hasExpired = Expire(always: true, isRing: false);
        _entity.UpdateTimers();

        return hasExpired;
    }

    private void OnRing()
    {
        Expire(always: false, isRing: true);
        _entity.UpdateTimers();
    }

    private bool Expire(bool always, bool isRing)
    {
        var hasExpired = false;
        bool hasMore;
        do
        {
            var now = _entity.GetNow();
            List<ExpiredMessage>? setAside;
            lock (_entity.SyncRoot)
            {
                var hasMemory = true;
                var count = 0;
                try
                {
                    while (count < GroupSize && (always || _entity.IsListenedTo) && _deadlines.TryGetDue(now, out var number))
                    {
                        hasExpired |= _entity.TryExpire(number);
                        count++;

                        // Last, so that the message is found again when there was no memory for this.
                        if (_entity.IsStored(number))
                        {
                            _deadlines.Take(number);
                        }
                    }
                }
                catch (OutOfMemoryException)
                {
                    // Not thrown again, because most callers have finished their own work.
                    hasMemory = false;
                }

                hasMore = count == GroupSize;
                if (!hasMore && _isDispatchStopped)
                {
                    _isDispatchStopped = false;
                    _entity.ContinueDispatch(now);
                    hasMore = _isDispatchStopped && hasMemory;
                }

                if (!hasMemory)
                {
                    // Also when nobody listens now: the timer then finds nothing to do.
                    _timer.Request(now + LockTimer.RetryDelay.Ticks);
                }
                else if (!hasMore)
                {
                    SetTimer(isRing);
                }

                setAside = _setAside;
                _setAside = null;
                _hasFollowUp = _isDispatchStopped;
            }

            foreach (var message in setAside ?? [])
            {
                _entity.DeadLetter(
                    message.SequenceNumber, message.Message, DeadLettering.TimeToLiveExpired, DeadLettering.TimeToLiveExpiredDescription);
            }
        }
        while (hasMore);

        return hasExpired;
    }

    /// <summary>Sets the timer to the next deadline. After it rang, it has to be set again even for the same time.</summary>
    private void SetTimer(bool isRing)
    {
        var next = _entity.IsListenedTo ? _deadlines.GetNextTicks() : LockTimer.Never;
        if (isRing || next != _timer.RequestedTicks)
        {
            _timer.Request(next);
        }
    }
}
