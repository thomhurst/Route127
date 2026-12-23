using System.IO.Pipelines;
using System.Threading.Tasks.Sources;

namespace Route127.Amqp.Server;

/// <summary>
/// Waits for a read or a flush of a <see cref="Pipe"/>, and still knows who waits when the pipe has lost that. A wait does not
/// allocate.
/// </summary>
/// <remarks>
/// <para>
/// A pipe forgets the waiting code before it passes it to its <see cref="PipeScheduler"/>. When that has no memory for a work item,
/// the pipe never runs the code again. The operation itself is complete then, so <see cref="Retry"/> can find it and run the code:
/// https://github.com/dotnet/runtime/blob/v11.0.1/src/libraries/System.IO.Pipelines/src/System/IO/Pipelines/PipeAwaitable.cs
/// </para>
/// <para>
/// The pipe does not get the waiting code, because nobody can tell whether it is lost or only late, and it must not run twice. It
/// gets a watcher, which runs the code if nobody else has. The watcher is an async method, because the thread pool needs an object
/// for each work item that is a delegate, but none for an async method.
/// </para>
/// <para>
/// Only one task may wait, and it must not need its context. <see cref="Retry"/> is thread-safe.
/// </para>
/// </remarks>
/// <param name="pipe">
/// The end of the pipe, or null for a transport that is not a pipe. The operations of the stream that TLS uses are passed on
/// unchanged: they run the waiting code without a queue, and nobody else may look at them while they complete.
/// </param>
/// <param name="queue">Runs an item on another thread, or returns false. Null for the thread pool. Tests pass their own.</param>
internal sealed class PipeWait<T>(IValueTaskSource<T>? pipe, Func<IThreadPoolWorkItem, bool>? queue) : IValueTaskSource<T>, IThreadPoolWorkItem
{
    private static readonly Func<IThreadPoolWorkItem, bool> DefaultQueue = static item => WorkQueue.TryQueue(item, preferLocal: true);

    private readonly Func<IThreadPoolWorkItem, bool> _queue = queue ?? DefaultQueue;
    private readonly Lock _lock = new();

    // Set by the task that waits, before it waits.
    private ValueTask<T> _operation;

    // The rest is guarded by _lock. The code that waits, or null. Whoever takes it runs it, so it runs once.
    private Action<object?>? _continuation;
    private object? _state;
    private Watcher? _watcher;

    // Whether the pipe does not know yet that somebody waits, because the watcher was busy.
    private bool _mustRegister;
    private bool _isRegistering;

    // Whether the pipe could not queue the watcher, or ran it at once, while it was told about it.
    private bool _isMissed;

    /// <summary>Whether a task waits and the pipe knows it. For tests.</summary>
    internal bool IsWaiting
    {
        get
        {
            lock (_lock)
            {
                return _continuation is not null && !_mustRegister;
            }
        }
    }

    /// <summary>Returns a task for the operation that <see cref="Retry"/> can complete. Await it once and at once.</summary>
    public ValueTask<T> WaitAsync(ValueTask<T> operation)
    {
        if (pipe is null || operation.IsCompleted)
        {
            return operation;
        }

        lock (_lock)
        {
            // Here, because an exception can still reach the caller. Later it would end the process.
            _watcher ??= StartWatcher();
        }

        _operation = operation;
        return new ValueTask<T>(this, token: 0);
    }

    /// <summary>
    /// Runs the waiting code on another thread when its operation is complete. Does no harm when the pipe runs it too. Returns
    /// false when there was no memory for that. Can be called under a lock.
    /// </summary>
    public bool Retry()
    {
        lock (_lock)
        {
            if (_continuation is null || !_operation.IsCompleted)
            {
                return true;
            }

            if (!_watcher!.IsIdle)
            {
                // The pipe has lost it, or it is late. It ends when it still comes. The new one is idle, so more calls for this
                // operation do not create another.
                try
                {
                    _watcher = StartWatcher();
                }
                catch (OutOfMemoryException)
                {
                    return false;
                }
            }
        }

        return _queue(this);
    }

    void IThreadPoolWorkItem.Execute() => Run();

    ValueTaskSourceStatus IValueTaskSource<T>.GetStatus(short token) =>
        _operation.IsCompleted ? ValueTaskSourceStatus.Succeeded : ValueTaskSourceStatus.Pending;

    // Throws when the operation has failed.
    T IValueTaskSource<T>.GetResult(short token) => _operation.GetAwaiter().GetResult();

    void IValueTaskSource<T>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        bool isMissed;
        lock (_lock)
        {
            _continuation = continuation;
            _state = state;
            _mustRegister = true;
            isMissed = RegisterIfIdle();
        }

        if (isMissed)
        {
            RunMissed();
        }
    }

    /// <summary>Tells the pipe who waits, unless the watcher is busy. Returns whether nobody runs the waiting code then.</summary>
    private bool RegisterIfIdle()
    {
        var watcher = _watcher!;
        if (!_mustRegister || !watcher.IsIdle)
        {
            return false;
        }

        _mustRegister = false;
        _isMissed = false;
        _isRegistering = true;
        watcher.IsIdle = false;
        try
        {
            // The pipe does not look at the token.
            pipe!.OnCompleted(watcher.Continuation!, watcher.State, token: 0, ValueTaskSourceOnCompletedFlags.None);
        }
        catch (OutOfMemoryException)
        {
            // The operation has completed meanwhile, and the pipe could not queue the watcher.
            watcher.IsIdle = true;
            _isMissed = true;
        }
        finally
        {
            _isRegistering = false;
        }

        return _isMissed;
    }

    private void RunMissed()
    {
        if (!Retry())
        {
            Run();
        }
    }

    /// <summary>
    /// Runs the waiting code if its operation is complete. A call can be late and belong to an earlier operation, so it proves
    /// nothing.
    /// </summary>
    private void Run()
    {
        Action<object?> continuation;
        object? state;
        lock (_lock)
        {
            if (_isRegistering)
            {
                // The pipe runs the watcher on the thread that tells it who waits, which has the lock.
                _isMissed = true;
                return;
            }

            if (_continuation is null || !_operation.IsCompleted)
            {
                return;
            }

            continuation = _continuation;
            state = _state;
            _continuation = null;
            _state = null;
            _mustRegister = false;
        }

        continuation(state);
    }

    /// <summary>Creates a watcher that is idle, or throws. Called under the lock.</summary>
    private Watcher StartWatcher()
    {
        var watcher = new Watcher(this);
        _ = WatchAsync(watcher);

        // The task has the exception when there was no memory for it.
        return watcher.IsIdle ? watcher : throw new OutOfMemoryException();
    }

    private async Task WatchAsync(Watcher watcher)
    {
        do
        {
            await new ValueTask(watcher, token: 0).ConfigureAwait(false);
            Run();
        }
        while (IsCurrent(watcher));
    }

    private bool IsCurrent(Watcher watcher)
    {
        lock (_lock)
        {
            return watcher == _watcher;
        }
    }

    private void OnIdle(Watcher watcher, Action<object?> continuation, object? state)
    {
        bool isMissed;
        lock (_lock)
        {
            watcher.Continuation = continuation;
            watcher.State = state;
            watcher.IsIdle = true;
            isMissed = watcher == _watcher && RegisterIfIdle();
        }

        if (isMissed)
        {
            RunMissed();
        }
    }

    /// <summary>What <see cref="WatchAsync"/> waits for. Knows how to resume that. Guarded by the lock.</summary>
    private sealed class Watcher(PipeWait<T> owner) : IValueTaskSource
    {
        public Action<object?>? Continuation { get; set; }

        public object? State { get; set; }

        /// <summary>Whether it waits and the pipe does not know it.</summary>
        public bool IsIdle { get; set; }

        ValueTaskSourceStatus IValueTaskSource.GetStatus(short token) => ValueTaskSourceStatus.Pending;

        void IValueTaskSource.GetResult(short token)
        {
        }

        void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            owner.OnIdle(this, continuation, state);
    }
}

/// <summary>Creates <see cref="PipeWait{T}"/> objects for the ends of a transport.</summary>
internal static class PipeWait
{
    // The types are not public. Kestrel uses them for connections without TLS, and Route127 for WebSockets. The ends are the
    // sources of their own operations.
    private static readonly Type ReaderType = new Pipe().Reader.GetType();
    private static readonly Type WriterType = new Pipe().Writer.GetType();

    public static PipeWait<ReadResult> ForReads(PipeReader input, Func<IThreadPoolWorkItem, bool>? queue) =>
        new(input.GetType() == ReaderType ? input as IValueTaskSource<ReadResult> : null, queue);

    public static PipeWait<FlushResult> ForFlushes(PipeWriter output, Func<IThreadPoolWorkItem, bool>? queue) =>
        new(output.GetType() == WriterType ? output as IValueTaskSource<FlushResult> : null, queue);
}
