namespace Route127.Bench.Load.Mixed;

/// <summary>Spreads the blocks of all senders evenly over time. Without a rate, nobody waits.</summary>
internal sealed class SoakPacer(TimeProvider time)
{
    /// <summary>
    /// After a stall, the senders catch up with at most this much. Otherwise a slow minute would be followed by one at the peak.
    /// </summary>
    private static readonly TimeSpan MaxCatchUp = TimeSpan.FromSeconds(1);

    private readonly Lock _lock = new();
    private TimeSpan? _interval;
    private DateTimeOffset _next;

    public void SetRate(double messagesPerSecond)
    {
        lock (_lock)
        {
            _interval = TimeSpan.FromSeconds(SoakPlan.BlockSize / messagesPerSecond);
            _next = time.GetUtcNow();
        }
    }

    public Task WaitAsync(CancellationToken cancellationToken)
    {
        TimeSpan delay;
        lock (_lock)
        {
            if (_interval is not { } interval)
            {
                return Task.CompletedTask;
            }

            var now = time.GetUtcNow();
            var start = _next < now - MaxCatchUp ? now - MaxCatchUp : _next;
            _next = start + interval;
            delay = start - now;
        }

        return delay > TimeSpan.Zero ? Task.Delay(delay, time, cancellationToken) : Task.CompletedTask;
    }
}
