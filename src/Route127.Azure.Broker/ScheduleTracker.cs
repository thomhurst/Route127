namespace Route127.Azure.Broker;

/// <summary>
/// When the scheduled messages of one entity become active. Not thread-safe: every member is called under the entity lock,
/// except <see cref="UpdateTimer"/>. Times are UTC ticks of the broker clock.
/// </summary>
/// <remarks>
/// The messages themselves are in the <see cref="MessageStore"/>, or in the <see cref="TopicSchedule"/> of a topic, which also
/// finds them by number. The heap of
/// <see cref="ExpiryTracker"/> is not specific to expiry: a scheduled time is a deadline too.
/// </remarks>
internal sealed class ScheduleTracker
{
    private readonly Func<long, bool> _isScheduled;
    private readonly LockTimer _timer;
    private ExpiryTracker _times;

    /// <summary>Creates a tracker without messages.</summary>
    /// <param name="clock">The broker clock.</param>
    /// <param name="onDue">Called without a lock when a message may be due. It has to end with <see cref="RestartTimer"/>.</param>
    /// <param name="isScheduled">Whether the message with a number is still scheduled. Called under the entity lock.</param>
    public ScheduleTracker(TimeProvider clock, Action onDue, Func<long, bool> isScheduled)
    {
        _isScheduled = isScheduled;
        _timer = new LockTimer(clock, onDue);
        _times = new ExpiryTracker(isScheduled);
    }

    /// <summary>The number of heap entries, with the stale ones, for tests.</summary>
    internal int EntryCount => _times.EntryCount;

    /// <summary>The number of heap entries that fit without new memory, for tests.</summary>
    internal int Capacity => _times.Capacity;

    /// <summary>Adds a message that the store just added.</summary>
    public void Add(long sequenceNumber, long scheduledTicks)
    {
        _times.Add(sequenceNumber, scheduledTicks);
        if (scheduledTicks < _timer.RequestedTicks)
        {
            _timer.Request(scheduledTicks);
        }
    }

    /// <summary>
    /// Returns the enqueued time of a message that becomes active, in UTC ticks. It is the scheduled time and not that of the
    /// timer, which rings a little later. Clients compare the two in whole seconds, and it must not be earlier, so a part of a
    /// millisecond is rounded up.
    /// </summary>
    /// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-sequencing</remarks>
    public static long GetEnqueuedTicks(long scheduledTicks) =>
        EntityTimes.ToMilliseconds(scheduledTicks + TimeSpan.TicksPerMillisecond - 1);

    /// <summary>Checks a request to cancel messages, before the entity lock.</summary>
    public static BrokerError CheckCancel(ReadOnlySpan<long> sequenceNumbers, IBrokerTransaction? transaction) =>
        // https://github.com/thomhurst/Route127/issues/34
        transaction is not null ? MessageEntity.NotSupported("Cancelling scheduled messages in a transaction")
        : sequenceNumbers.IsEmpty ? new BrokerError(BrokerErrorCode.InvalidArgument, "There are no sequence numbers to cancel.")
        : default;

    /// <summary>Cancels all of these messages, or none when one of them is not scheduled.</summary>
    /// <param name="sequenceNumbers">The numbers. The same one can occur twice.</param>
    /// <param name="remove">Removes a scheduled message from where it is stored.</param>
    public BrokerError Cancel(ReadOnlySpan<long> sequenceNumbers, Action<long> remove)
    {
        foreach (var number in sequenceNumbers)
        {
            if (!_isScheduled(number))
            {
                return new BrokerError(BrokerErrorCode.MessageNotFound);
            }
        }

        foreach (var number in sequenceNumbers)
        {
            if (_isScheduled(number))
            {
                remove(number);
                _times.OnEntryRemoved();
            }
        }

        AdjustTimer();

        return default;
    }

    /// <summary>
    /// Takes the due message with the earliest time. Messages with the same time are in sequence number order. Returns false when
    /// none is due.
    /// </summary>
    public bool TryTakeDue(long nowTicks, out long sequenceNumber, out long scheduledTicks)
    {
        sequenceNumber = 0;
        scheduledTicks = _times.GetNextTicks();

        return scheduledTicks <= nowTicks && _times.TakeDue(nowTicks, new Span<long>(ref sequenceNumber)) == 1;
    }

    /// <summary>Sets the timer to another time when messages were removed, or turns it off after the last one.</summary>
    private void AdjustTimer()
    {
        var next = _times.GetNextTicks();
        if (next != _timer.RequestedTicks)
        {
            _timer.Request(next);
        }
    }

    /// <summary>Sets the timer again after it rang, or leaves it off when nothing is scheduled.</summary>
    public void RestartTimer() => _timer.Request(_times.GetNextTicks());

    /// <summary>Forgets every message and turns the timer off, because the entity is deleted.</summary>
    public void Clear()
    {
        _times = new ExpiryTracker(_isScheduled);
        AdjustTimer();
    }

    /// <summary>Passes a change to the timer. Every call that can change the schedule ends with it, after releasing the entity lock.</summary>
    public void UpdateTimer() => _timer.Apply();
}
