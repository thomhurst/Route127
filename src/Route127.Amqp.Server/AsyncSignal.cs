using System.Threading.Tasks.Sources;

namespace Route127.Amqp.Server;

/// <summary>
/// Wakes one waiting task. Any number of <see cref="Set"/> calls before the next wait merge into one. Does not allocate.
/// </summary>
/// <remarks>
/// Only one task may wait. <see cref="Set"/> is thread-safe and never runs the waiting code itself, so it can be called
/// under a lock. <see cref="SetAndRun"/> is thread-safe too, but can run the waiting code, so never call it under a lock.
/// </remarks>
internal sealed class AsyncSignal : IValueTaskSource
{
    private const int Idle = 0;
    private const int Signalled = 1;
    private const int Waiting = 2;

    private ManualResetValueTaskSourceCore<bool> _source = new() { RunContinuationsAsynchronously = true };
    private int _state;

    /// <summary>Wakes the task on another thread.</summary>
    public void Set() => Wake(runHere: false);

    /// <summary>Wakes the task and runs it on this thread, until it waits for something.</summary>
    public void SetAndRun() => Wake(runHere: true);

    private void Wake(bool runHere)
    {
        while (true)
        {
            switch (Volatile.Read(ref _state))
            {
                case Signalled:
                    return;
                case Idle:
                    if (Interlocked.CompareExchange(ref _state, Signalled, Idle) == Idle)
                    {
                        return;
                    }

                    break;
                default:
                    if (Interlocked.CompareExchange(ref _state, Idle, Waiting) == Waiting)
                    {
                        // Only the caller that ended the wait gets here, and the next wait cannot start before the result is set.
                        _source.RunContinuationsAsynchronously = !runHere;
                        _source.SetResult(true);
                        return;
                    }

                    break;
            }
        }
    }

    public ValueTask WaitAsync()
    {
        _source.Reset();
        if (Interlocked.CompareExchange(ref _state, Waiting, Idle) == Idle)
        {
            return new ValueTask(this, _source.Version);
        }

        Volatile.Write(ref _state, Idle);
        return default;
    }

    void IValueTaskSource.GetResult(short token) => _source.GetResult(token);

    ValueTaskSourceStatus IValueTaskSource.GetStatus(short token) => _source.GetStatus(token);

    void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _source.OnCompleted(continuation, state, token, flags);
}
