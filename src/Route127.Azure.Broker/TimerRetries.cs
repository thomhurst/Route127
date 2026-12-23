using Microsoft.Extensions.Logging;

namespace Route127.Azure.Broker;

/// <summary>
/// Tries again to create the timers of the <see cref="LockTimer"/>s that had no memory for it. One for each broker. Its own timer
/// exists from the start and only runs while a <see cref="LockTimer"/> waits.
/// </summary>
/// <remarks>Thread-safe. The lock guards only the chain, and no other lock or clock is used while it is held.</remarks>
internal sealed class TimerRetries
{
    private readonly Lock _lock = new();
    private readonly ITimer _timer;

    // A chain through the waiting timers themselves, because there is no memory for a list.
    private LockTimer? _first;

    /// <summary>Creates the timer, which is off.</summary>
    /// <param name="connectionClock">The connection clock: memory comes back whatever a test does with the time of the broker.</param>
    /// <param name="logger">Learns when there is no memory. Must not throw.</param>
    public TimerRetries(TimeProvider connectionClock, ILogger logger)
    {
        Logger = logger;
        _timer = connectionClock.CreateTimer(
            static state => ((TimerRetries)state!).OnTimer(), this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
    }

    /// <summary>Learns when there is no memory. Must not throw.</summary>
    public ILogger Logger { get; }

    /// <summary>Calls <see cref="LockTimer.Apply"/> after <see cref="LockTimer.RetryDelay"/>. Allocates nothing. Called without a lock.</summary>
    public void Add(LockTimer timer)
    {
        bool isFirst;
        lock (_lock)
        {
            if (timer.IsInRetries)
            {
                return;
            }

            isFirst = _first is null;
            timer.IsInRetries = true;
            timer.NextInRetries = _first;
            _first = timer;
        }

        // Only for the first one: the others would otherwise move the retry later each time, and it might never come. After the
        // timer is in the chain, so that a callback that runs now cannot miss it.
        if (isFirst)
        {
            _timer.Change(LockTimer.RetryDelay, Timeout.InfiniteTimeSpan);
        }
    }

    private void OnTimer()
    {
        LockTimer? next;
        lock (_lock)
        {
            next = _first;
            _first = null;
        }

        while (next is { } timer)
        {
            lock (_lock)
            {
                // Before the call below, which can add it again.
                next = timer.NextInRetries;
                timer.NextInRetries = null;
                timer.IsInRetries = false;
            }

            timer.Apply();
        }
    }
}
