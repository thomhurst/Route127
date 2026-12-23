namespace Route127.Bench.Load;

/// <summary>
/// Says when a server has made no progress for too long. The caller looks again and again, and the time between two looks
/// counts only up to a part of the limit.
/// </summary>
/// <remarks>
/// The tool and the server can stop together, for example when the machine is out of memory or the processes are frozen. The
/// server could do nothing in that time. Without the maximum, the first look after such a pause would end the run and report
/// messages as lost that arrive a moment later.
/// </remarks>
internal sealed class ProgressLimit(TimeProvider time, TimeSpan limit)
{
    /// <summary>A server that does nothing is found after this many looks at the latest, and after the limit at the earliest.</summary>
    private const int Looks = 20;

    private readonly TimeSpan _longestStep = limit / Looks;
    private long _lastLook = time.GetTimestamp();
    private TimeSpan _silence;

    /// <summary>Call this when there was progress since the last look.</summary>
    public void Restart()
    {
        _lastLook = time.GetTimestamp();
        _silence = TimeSpan.Zero;
    }

    /// <summary>Call this when there was no progress since the last look. Returns true when the limit has passed.</summary>
    public bool HasPassed()
    {
        var now = time.GetTimestamp();
        var step = time.GetElapsedTime(_lastLook, now);
        _lastLook = now;
        _silence += step < _longestStep ? step : _longestStep;
        return _silence >= limit;
    }
}
