using System.Diagnostics;

namespace Route127.Azure.Broker;

/// <summary>
/// Returns memory to the operating system after a load peak. The garbage collector keeps it otherwise, because it expects the
/// next peak.
/// </summary>
/// <remarks>
/// It runs one blocking collection when the <see cref="MemoryBudget"/> has fallen below 25% of its peak and no message was sent or
/// delivered for a while. That stops every thread of the process, so it is off unless the host asks for it.
/// The budget starts the timer when enough is released, so an idle broker has none that runs. Traffic only sets a flag, which the
/// timer looks at: the hot paths read no clock. A collection therefore comes 10 to 20 seconds after the last message.
/// docs/architecture.md, section "Memory after a load peak", has the reason for each number.
/// </remarks>
public sealed class MemoryTrimmer : IThreadPoolWorkItem, IDisposable
{
    /// <summary>A lower peak is not worth a collection.</summary>
    internal const long MinimumPeak = 32 * 1024 * 1024;

    /// <summary>The budget has to fall below the peak divided by this.</summary>
    internal const int PeakDivisor = 4;

    /// <summary>How long no message may be sent or delivered before a collection.</summary>
    internal static readonly TimeSpan IdleTime = TimeSpan.FromSeconds(10);

    /// <summary>The shortest time between two collections.</summary>
    internal static readonly TimeSpan MinimumInterval = TimeSpan.FromMinutes(1);

    private readonly MemoryBudget _budget;
    private readonly TimeProvider _clock;
    private readonly Func<TimeSpan> _collect;
    private readonly ITimer _timer;

    // The highest use since the last collection. Only a release updates it, because every peak ends with one.
    private long _peak;

    // 1 from the release that starts the timer until the timer is no longer needed. Its owner is the only one that sets the timer.
    private int _isPending;
    private volatile bool _hasTraffic;

    // Only the owner of _isPending uses it.
    private long? _lastTrim;

    /// <summary>Starts to watch a budget. Called before anything uses the budget, and once for each budget.</summary>
    /// <param name="budget">The budget.</param>
    /// <param name="connectionClock">The connection clock: memory is in use whatever a test does with the time of the broker.</param>
    public MemoryTrimmer(MemoryBudget budget, TimeProvider connectionClock)
        : this(budget, connectionClock, Collect)
    {
    }

    /// <summary>Creates a trimmer with another collection, which returns how long it took, for tests.</summary>
    internal MemoryTrimmer(MemoryBudget budget, TimeProvider connectionClock, Func<TimeSpan> collect)
    {
        ArgumentNullException.ThrowIfNull(budget);
        ArgumentNullException.ThrowIfNull(connectionClock);
        _budget = budget;
        _clock = connectionClock;
        _collect = collect;
        _timer = connectionClock.CreateTimer(
            static state => ((MemoryTrimmer)state!).OnTimer(), this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        budget.Trimmer = this;
    }

    /// <summary>Whether the timer runs, or is about to. Visible for tests.</summary>
    internal bool IsPending => Volatile.Read(ref _isPending) != 0;

    /// <summary>Stops the timer.</summary>
    public void Dispose() => _timer.Dispose();

    /// <summary>Starts the timer. Not called under a lock, unlike the release that asked for it.</summary>
    void IThreadPoolWorkItem.Execute()
    {
        // Messages before this moment are old enough when the timer rings.
        _hasTraffic = false;
        Wait(IdleTime);
    }

    /// <summary>Called for each message that is sent or delivered, also under a lock.</summary>
    internal void RecordTraffic()
    {
        // Only read most of the time, so that the processors can share it.
        if (!_hasTraffic)
        {
            _hasTraffic = true;
        }
    }

    /// <summary>Called after each release, also under a lock.</summary>
    /// <param name="before">The use before the release.</param>
    /// <param name="used">The use after it.</param>
    internal void OnReleased(long before, long used)
    {
        var peak = Volatile.Read(ref _peak);
        while (before > peak)
        {
            var found = Interlocked.CompareExchange(ref _peak, before, peak);
            peak = found == peak ? before : found;
        }

        StartWhenDrained(used, peak);
    }

    private static bool IsDrained(long used, long peak) => peak > MinimumPeak && used < peak / PeakDivisor;

    /// <summary>Returns the real time that the process stood still, which no clock of a test changes.</summary>
    private static TimeSpan Collect()
    {
        var start = Stopwatch.GetTimestamp();
        GC.Collect(GC.MaxGeneration, GCCollectionMode.Aggressive, blocking: true, compacting: true);

        return Stopwatch.GetElapsedTime(start);
    }

    private void StartWhenDrained(long used, long peak)
    {
        if (IsDrained(used, peak) && !IsPending && Interlocked.CompareExchange(ref _isPending, 1, 0) == 0)
        {
            // The caller can hold the lock of an entity, under which no timer may be set.
            try
            {
                ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
            }
            catch (OutOfMemoryException)
            {
                // The next release tries again.
                Interlocked.Exchange(ref _isPending, 0);
            }
        }
    }

    private void OnTimer()
    {
        try
        {
            Trim();
        }
        catch (OutOfMemoryException exception)
        {
            // It would end the process.
            BrokerLog.TimerFailed(_budget.Logger, exception);
            Wait(LockTimer.RetryDelay);
        }
    }

    private void Trim()
    {
        if (!IsDrained(_budget.UsedInBytes, Volatile.Read(ref _peak)))
        {
            Finish();
            return;
        }

        if (_hasTraffic)
        {
            _hasTraffic = false;
            Wait(IdleTime);
            return;
        }

        if (_lastTrim is { } last && MinimumInterval - _clock.GetElapsedTime(last) is { Ticks: > 0 } rest)
        {
            Wait(rest);
            return;
        }

        var pause = _collect();
        _lastTrim = _clock.GetTimestamp();
        Interlocked.Exchange(ref _peak, _budget.UsedInBytes);
        BrokerLog.MemoryGivenBack(_budget.Logger, pause.TotalMilliseconds);
        Finish();
    }

    /// <summary>Lets the next release start the timer again.</summary>
    private void Finish()
    {
        Interlocked.Exchange(ref _isPending, 0);

        // A release just before that did not start it.
        StartWhenDrained(_budget.UsedInBytes, Volatile.Read(ref _peak));
    }

    // A timer drops fractions of a millisecond, and would ring too early.
    private void Wait(TimeSpan time) =>
        _timer.Change(TimeSpan.FromMilliseconds(Math.Ceiling(time.TotalMilliseconds)), Timeout.InfiniteTimeSpan);
}
