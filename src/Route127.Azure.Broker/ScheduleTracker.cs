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
    private readonly Action<long> _remove;
    private readonly LockTimer _timer;
    private ExpiryTracker _times;

    /// <summary>Creates a tracker without messages.</summary>
    /// <param name="clock">The broker clock.</param>
    /// <param name="onDue">Called without a lock when a message may be due. It has to end with <see cref="RestartTimer"/>.</param>
    /// <param name="isScheduled">Whether the message with a number is still scheduled. Called under the entity lock.</param>
    /// <param name="remove">Removes a cancelled message from where it is stored. Called under the entity lock.</param>
    /// <param name="retries">Tries again when there is no memory for the timer. Null is only for tests.</param>
    public ScheduleTracker(
        TimeProvider clock, Action onDue, Func<long, bool> isScheduled, Action<long> remove, TimerRetries? retries = null)
    {
        _isScheduled = isScheduled;
        _remove = remove;
        _timer = new LockTimer(clock, onDue, retries);
        _times = new ExpiryTracker(isScheduled);
    }

    /// <summary>The number of heap entries, with the stale ones, for tests.</summary>
    internal int EntryCount => _times.EntryCount;

    /// <summary>The number of heap entries that fit without new memory, for tests.</summary>
    internal int Capacity => _times.Capacity;

    /// <summary>Gets the memory for one more message, so that <see cref="Add"/> cannot fail.</summary>
    public void Reserve() => _times.Reserve();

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
    public static BrokerError CheckCancel(ReadOnlySpan<long> sequenceNumbers) =>
        sequenceNumbers.IsEmpty ? new BrokerError(BrokerErrorCode.InvalidArgument, "There are no sequence numbers to cancel.") : default;

    /// <summary>Cancels all of these messages, or none when one of them is not scheduled. Needs no memory.</summary>
    /// <param name="sequenceNumbers">The numbers. The same one can occur twice.</param>
    public BrokerError Cancel(ReadOnlySpan<long> sequenceNumbers)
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
                _remove(number);
                _times.OnEntryRemoved();
            }
        }

        AdjustTimer();

        return default;
    }

    /// <summary>
    /// Finds the due message with the earliest time. Messages with the same time are in sequence number order. Returns false when
    /// none is due. It is found again until <see cref="Take"/>, so that it is not lost when there is no memory to make it active.
    /// </summary>
    public bool TryGetDue(long nowTicks, out long sequenceNumber, out long scheduledTicks)
    {
        scheduledTicks = _times.GetNext(out sequenceNumber);

        return scheduledTicks <= nowTicks;
    }

    /// <summary>Forgets the message that <see cref="TryGetDue"/> has just found.</summary>
    public void Take() => _times.TakeNext();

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
