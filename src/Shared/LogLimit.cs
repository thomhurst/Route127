namespace Route127.Logging;

/// <summary>
/// Limits a warning that clients can cause as often as they like: at most <paramref name="events"/> in each <see cref="Interval"/>.
/// Counts the others, so that the next warning can name their number.
/// </summary>
/// <param name="events">The most warnings in one interval.</param>
/// <remarks>Any thread can use it. Like <see cref="LogText"/>, this file is compiled into every library that needs it.</remarks>
internal sealed class LogLimit(int events)
{
    /// <summary>An interval starts with its first warning. Our own choice.</summary>
    public static readonly TimeSpan Interval = TimeSpan.FromMinutes(1);

    // Also the lock for the other fields.
    private readonly Lock _lock = new();
    private long? _started;
    private int _logged;
    private long _unlogged;

    /// <summary>Returns whether to log a warning now. Otherwise counts it as left out.</summary>
    /// <param name="connectionClock">The connection clock. Always the same one.</param>
    /// <param name="unlogged">The warnings that were left out since the last one.</param>
    public bool TryTake(TimeProvider connectionClock, out long unlogged)
    {
        var now = connectionClock.GetTimestamp();
        lock (_lock)
        {
            if (_started is not { } started || connectionClock.GetElapsedTime(started, now) >= Interval)
            {
                _started = now;
                _logged = 0;
            }

            if (_logged == events)
            {
                _unlogged++;
                unlogged = 0;
                return false;
            }

            _logged++;
            unlogged = _unlogged;
            _unlogged = 0;
            return true;
        }
    }
}
