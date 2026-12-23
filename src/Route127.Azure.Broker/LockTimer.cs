namespace Route127.Azure.Broker;

/// <summary>
/// The only timer of a <see cref="LockTracker"/>, a <see cref="DuplicateDetector"/>, a <see cref="ScheduleTracker"/>, a
/// <see cref="MessageExpiry"/> or the <see cref="IdleDeletion"/> of a namespace, whose lock is then the one that guards it instead
/// of an entity lock. Rings at or after a requested time.
/// </summary>
/// <remarks>
/// The time is requested under the entity lock, and <see cref="Apply"/> passes it to the timer after the lock is released. A
/// clock that a test controls can run callbacks inside any of its calls, so none is made under the lock.
/// </remarks>
internal sealed class LockTimer
{
    /// <summary>Requests that the timer does not ring.</summary>
    public const long Never = long.MaxValue;

    // The clock can be set back by any amount, but a timer accepts at most about 49 days. When it rings too early, the
    // callback finds nothing to do and requests the time again.
    private static readonly TimeSpan MaxWait = TimeSpan.FromDays(1);

    private const int MarginGrowth = 8;

    private readonly TimeProvider _clock;
    private readonly Action _ring;

    // Created when it is first needed, because most entities never need it. Only the thread that sets it uses it.
    private ITimer? _timer;
    private long _requestedTicks = Never;
    private bool _isStale;
    private int _calls;

    public LockTimer(TimeProvider clock, Action ring)
    {
        _clock = clock;
        _ring = ring;
    }

    /// <summary>The requested time in UTC ticks, or <see cref="Never"/>. Read under the entity lock.</summary>
    public long RequestedTicks => _requestedTicks;

    /// <summary>Requests a time. Called under the entity lock, and followed by <see cref="Apply"/>.</summary>
    /// <param name="ticks">The time in UTC ticks, or <see cref="Never"/>.</param>
    public void Request(long ticks)
    {
        Volatile.Write(ref _requestedTicks, ticks);
        Volatile.Write(ref _isStale, true);
    }

    /// <summary>
    /// Sets the timer to the requested time. Does nothing when it is already set, so every call to the entity can end with it.
    /// Called without a lock.
    /// </summary>
    public void Apply()
    {
        // One thread at a time sets the timer, so that an older request cannot replace a newer one. A thread that comes
        // meanwhile, or a callback inside one of the calls below, leaves its request to that thread.
        if (!Volatile.Read(ref _isStale) || Interlocked.Increment(ref _calls) != 1)
        {
            return;
        }

        int calls;
        do
        {
            calls = Volatile.Read(ref _calls);

            // Clear first: a request that comes after the read below then marks the timer as stale again.
            Interlocked.Exchange(ref _isStale, false);
            SetTimer(Volatile.Read(ref _requestedTicks));
        }
        while (Interlocked.Add(ref _calls, -calls) != 0);
    }

    private void SetTimer(long ticks)
    {
        if (_timer is null)
        {
            if (ticks == Never)
            {
                return;
            }

            _timer = _clock.CreateTimer(static state => ((Action)state!)(), _ring, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        }

        // A clock that a test controls can advance between reading it and setting the timer. The timer then counts from the later
        // time and rings too late, or never. So check that the wait is not longer than what is left after setting it.
        var wait = GetWait(ticks);
        var margin = TimeSpan.Zero;
        for (var isFirst = true; ; isFirst = false)
        {
            _timer.Change(wait, Timeout.InfiniteTimeSpan);
            var left = GetWait(ticks);
            if (wait <= left)
            {
                return;
            }

            // The clock advanced once, or it advances each time it is read. Only the second case needs a shorter wait. The margin
            // grows until the wait is short enough or zero, so 13 reads are enough for any clock. When the timer then rings too
            // early, the callback requests the time again.
            if (!isFirst)
            {
                margin = Max(margin * MarginGrowth, wait - left);
            }

            wait = Max(left - margin, TimeSpan.Zero);
        }
    }

    private static TimeSpan Max(TimeSpan first, TimeSpan second) => first > second ? first : second;

    private TimeSpan GetWait(long ticks)
    {
        if (ticks == Never)
        {
            return Timeout.InfiniteTimeSpan;
        }

        // Timers count whole milliseconds and drop the rest. Rounding up avoids a call just before the time.
        var wait = TimeSpan.FromMilliseconds(Math.Ceiling(TimeSpan.FromTicks(ticks - _clock.GetUtcNow().UtcTicks).TotalMilliseconds));

        return wait < TimeSpan.Zero ? TimeSpan.Zero : wait > MaxWait ? MaxWait : wait;
    }
}
