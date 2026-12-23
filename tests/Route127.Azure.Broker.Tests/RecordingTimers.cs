namespace Route127.Azure.Broker.Tests;

/// <summary>A clock that records the timers that it creates and how they are set.</summary>
internal sealed class RecordingTimers(TimeProvider clock) : TimeProvider
{
    // Two entities can create their timers at the same time.
    private readonly Lock _lock = new();
    private readonly List<RecordedTimer> _timers = [];
    private Action? _onNextRead;

    public IReadOnlyList<RecordedTimer> Created
    {
        get { lock (_lock) { return [.. _timers]; } }
    }

    /// <summary>Leaves the timers that exist now out of <see cref="Created"/>. A broker has one from the start.</summary>
    public void ForgetCreated()
    {
        lock (_lock)
        {
            _timers.Clear();
        }
    }

    /// <summary>Called when an entity creates its timer, which it does without a lock.</summary>
    public Action OnCreate { get; set; } = () => { };

    /// <summary>
    /// Gets the exceptions of callbacks. When null, they reach the clock, and a <c>FakeTimeProvider</c> then never rings a
    /// timer again.
    /// </summary>
    public Action<Exception>? OnException { get; set; }

    /// <summary>Called once, when the clock is read next. The broker never does that under a lock.</summary>
    public Action? OnNextRead
    {
        get => _onNextRead;
        set => _onNextRead = value;
    }

    /// <summary>Called for each read of the timestamp, on the thread that reads.</summary>
    public Action? OnGetTimestamp { get; set; }

    public override DateTimeOffset GetUtcNow()
    {
        Interlocked.Exchange(ref _onNextRead, null)?.Invoke();

        return clock.GetUtcNow();
    }

    public override long TimestampFrequency => clock.TimestampFrequency;

    public override long GetTimestamp()
    {
        OnGetTimestamp?.Invoke();

        return clock.GetTimestamp();
    }

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var timer = new RecordedTimer(clock, Ring, state, dueTime, period);
        lock (_lock)
        {
            _timers.Add(timer);
        }

        OnCreate();

        return timer;

        void Ring(object? argument)
        {
            try
            {
                callback(argument);
            }
            catch (Exception exception) when (OnException is not null)
            {
                OnException(exception);
            }
        }
    }

    internal sealed class RecordedTimer : ITimer
    {
        private readonly ITimer _timer;
        private int _changes;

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

        /// <summary>
        /// How often the timer was set or stopped. It counts a change once that is complete, so a test that waits for it on another
        /// thread can advance the clock.
        /// </summary>
        public int Changes => Volatile.Read(ref _changes);

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            // Before the change, because a timer without a wait can ring during it.
            Wait = dueTime;
            var isChanged = _timer.Change(dueTime, period);
            Interlocked.Increment(ref _changes);
            return isChanged;
        }

        public void Dispose() => _timer.Dispose();

        public ValueTask DisposeAsync() => _timer.DisposeAsync();
    }
}
