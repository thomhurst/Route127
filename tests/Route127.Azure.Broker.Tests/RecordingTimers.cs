namespace Route127.Azure.Broker.Tests;

/// <summary>A clock that records the timers that it creates and how they are set.</summary>
internal sealed class RecordingTimers(TimeProvider clock) : TimeProvider
{
    // Two entities can create their timers at the same time.
    private readonly Lock _lock = new();
    private readonly List<RecordedTimer> _timers = [];

    public IReadOnlyList<RecordedTimer> Created
    {
        get { lock (_lock) { return [.. _timers]; } }
    }

    /// <summary>Called when an entity creates its timer, which it does without a lock.</summary>
    public Action OnCreate { get; set; } = () => { };

    public override DateTimeOffset GetUtcNow() => clock.GetUtcNow();

    public override long TimestampFrequency => clock.TimestampFrequency;

    public override long GetTimestamp() => clock.GetTimestamp();

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var timer = new RecordedTimer(clock, callback, state, dueTime, period);
        lock (_lock)
        {
            _timers.Add(timer);
        }

        OnCreate();

        return timer;
    }

    internal sealed class RecordedTimer : ITimer
    {
        private readonly ITimer _timer;

        public RecordedTimer(TimeProvider clock, TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            Wait = dueTime;
            _timer = clock.CreateTimer(
                argument =>
                {
                    Rings++;
                    Wait = Timeout.InfiniteTimeSpan;
                    callback(argument);
                },
                state, dueTime, period);
        }

        /// <summary>How long the timer was last set to wait. Infinite when it is not set.</summary>
        public TimeSpan Wait { get; private set; }

        public bool IsSet => Wait != Timeout.InfiniteTimeSpan;

        public int Rings { get; private set; }

        /// <summary>How often the timer was set or stopped.</summary>
        public int Changes { get; private set; }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            Wait = dueTime;
            Changes++;
            return _timer.Change(dueTime, period);
        }

        public void Dispose() => _timer.Dispose();

        public ValueTask DisposeAsync() => _timer.DisposeAsync();
    }
}
