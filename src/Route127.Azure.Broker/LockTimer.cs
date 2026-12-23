using Microsoft.Extensions.Logging.Abstractions;

namespace Route127.Azure.Broker;

/// <summary>
/// The only timer of a <see cref="LockTracker"/>, a <see cref="DuplicateDetector"/>, a <see cref="ScheduleTracker"/>, a
/// <see cref="MessageExpiry"/> or the <see cref="IdleDeletion"/> of a namespace, whose lock is then the one that guards it instead
/// of an entity lock. Rings at or after a requested time.
/// </summary>
/// <remarks>
/// The time is requested under the entity lock, and <see cref="Apply"/> passes it to the timer after the lock is released. A
/// clock that a test controls can run callbacks inside any of its calls, so none is made under the lock.
/// <para>
/// A callback that runs out of memory would end the process, and all messages would be lost. The timer rings again instead. When
/// there is no memory for the timer itself, <see cref="TimerRetries"/> tries again.
/// </para>
/// </remarks>
internal sealed class LockTimer
{
    /// <summary>Requests that the timer does not ring.</summary>
    public const long Never = long.MaxValue;

    // The clock can be set back by any amount, but a timer accepts at most about 49 days. When it rings too early, the
    // callback finds nothing to do and requests the time again.
    private static readonly TimeSpan MaxWait = TimeSpan.FromDays(1);

    /// <summary>When the timer rings again after its callback had no memory.</summary>
    internal static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(1);

    private const int MarginGrowth = 8;

    private readonly TimeProvider _clock;
    private readonly Action _ring;
    private readonly TimerRetries? _retries;

    // Created when it is first needed, because most entities never need it. Only the thread that sets it uses it.
    private ITimer? _timer;
    private long _requestedTicks = Never;
    private bool _isStale;
    private int _calls;

    // When to ring again after the callback had no memory, in UTC ticks. Until then it replaces the requested time, which can be the
    // one that has just passed, or a later one that does not cover what the callback left.
    private long _retryTicks = Never;

    /// <summary>Creates a timer that is off.</summary>
    /// <param name="clock">The clock.</param>
    /// <param name="ring">The callback. It can ring early, and has to request the next time.</param>
    /// <param name="retries">Tries again when there is no memory for the timer. Null leaves that to the next call, for tests.</param>
    public LockTimer(TimeProvider clock, Action ring, TimerRetries? retries = null)
    {
        _clock = clock;
        _ring = ring;
        _retries = retries;
    }

    /// <summary>The next one in the chain of <see cref="TimerRetries"/>, which alone uses this and the next member.</summary>
    internal LockTimer? NextInRetries { get; set; }

    /// <summary>Whether the timer is in that chain.</summary>
    internal bool IsInRetries { get; set; }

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
    /// Called without a lock. When there is no memory for the timer, <see cref="TimerRetries"/> calls this again.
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
            var ticks = Volatile.Read(ref _requestedTicks);
            var retryTicks = Volatile.Read(ref _retryTicks);
            SetTimer(retryTicks == Never ? ticks : retryTicks);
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

            try
            {
                _timer = _clock.CreateTimer(
                    static state => ((LockTimer)state!).Ring(), this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            }
            catch (OutOfMemoryException exception)
            {
                Volatile.Write(ref _isStale, true);
                LogFailure(exception);
                _retries?.Add(this);
                return;
            }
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

    private void Ring()
    {
        // First, because this call does what the failed one left, unless it fails too.
        Volatile.Write(ref _retryTicks, Never);
        try
        {
            _ring();
        }
        catch (OutOfMemoryException exception)
        {
            LogFailure(exception);

            // Not a request, which needs the lock, and which another thread could replace with a later time.
            Volatile.Write(ref _retryTicks, _clock.GetUtcNow().UtcTicks + RetryDelay.Ticks);
            Volatile.Write(ref _isStale, true);
            Apply();
        }
    }

    private void LogFailure(OutOfMemoryException exception) => BrokerLog.TimerFailed(_retries?.Logger ?? NullLogger.Instance, exception);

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
