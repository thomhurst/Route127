using System.Threading.Tasks.Sources;

namespace Route127.Amqp.Server;

/// <summary>
/// Wakes one waiting task. Any number of <see cref="Set"/> calls before the next wait merge into one. Does not allocate.
/// </summary>
/// <remarks>
/// Only one task may wait. <see cref="Set"/> is thread-safe and never runs the waiting code itself, so it can be called
/// under a lock. <see cref="SetAndRun"/> is thread-safe too, but can run the waiting code, so never call it under a lock.
/// Neither throws when the thread pool has no memory for the task: it then goes on waiting until the next call wakes it, and
/// <see cref="Set"/> returns false.
/// </remarks>
/// <param name="queue">Runs an item on another thread, or returns false. Null for the thread pool. Tests pass their own.</param>
internal sealed class AsyncSignal(Func<IThreadPoolWorkItem, bool>? queue = null) : IValueTaskSource, IThreadPoolWorkItem
{
    private const int Idle = 0;
    private const int Signalled = 1;
    private const int Waiting = 2;

    private static readonly Func<IThreadPoolWorkItem, bool> DefaultQueue = static item => WorkQueue.TryQueue(item, preferLocal: true);

    private readonly Func<IThreadPoolWorkItem, bool> _queue = queue ?? DefaultQueue;

    // Runs the waiting code where the result is set. It would lose that code if it could not queue it, so Wake queues this object
    // instead.
    private ManualResetValueTaskSourceCore<bool> _source;
    private int _state;

    /// <summary>Wakes the task on another thread. Returns false when there was no memory for that.</summary>
    public bool Set() => Wake(runHere: false);

    /// <summary>Wakes the task and runs it on this thread, until it waits for something.</summary>
    public void SetAndRun() => Wake(runHere: true);

    private bool Wake(bool runHere)
    {
        while (true)
        {
            switch (Volatile.Read(ref _state))
            {
                case Signalled:
                    return true;
                case Idle:
                    if (Interlocked.CompareExchange(ref _state, Signalled, Idle) == Idle)
                    {
                        return true;
                    }

                    break;
                default:
                    if (Interlocked.CompareExchange(ref _state, Idle, Waiting) == Waiting)
                    {
                        // Only the caller that ended the wait gets here, and the next wait cannot start before the result is set.
                        if (runHere)
                        {
                            _source.SetResult(true);
                        }
                        else if (!_queue(this))
                        {
                            // Also replaces a signal that came meanwhile, because the task still waits.
                            Volatile.Write(ref _state, Waiting);
                            return false;
                        }

                        return true;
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

    void IThreadPoolWorkItem.Execute() => _source.SetResult(true);

    void IValueTaskSource.GetResult(short token) => _source.GetResult(token);

    ValueTaskSourceStatus IValueTaskSource.GetStatus(short token) => _source.GetStatus(token);

    void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _source.OnCompleted(continuation, state, token, flags);
}
