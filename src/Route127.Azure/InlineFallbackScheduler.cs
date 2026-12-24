using System.IO.Pipelines;

namespace Route127.Azure;

/// <summary>
/// Runs work on the thread pool, or at once on the calling thread when the pool has no memory for it. A <see cref="Pipe"/> has
/// already forgotten the work then, so with an exception it would never run.
/// </summary>
/// <remarks>Only for a side of a pipe whose other side is never used under a lock.</remarks>
/// <param name="queue">Queues the work, or throws. Null for the thread pool. Tests pass their own.</param>
internal sealed class InlineFallbackScheduler(Action<Action<object?>, object?>? queue = null) : PipeScheduler
{
    // The same as PipeScheduler.ThreadPool when a pipe calls it.
    private static readonly Action<Action<object?>, object?> DefaultQueue =
        static (action, state) => System.Threading.ThreadPool.UnsafeQueueUserWorkItem(action, state, preferLocal: true);

    private readonly Action<Action<object?>, object?> _queue = queue ?? DefaultQueue;

    public static InlineFallbackScheduler Instance { get; } = new();

    public override void Schedule(Action<object?> action, object? state)
    {
        try
        {
            _queue(action, state);
            return;
        }
        catch (OutOfMemoryException)
        {
            // The work runs outside this block, so that it does not run while the exception is handled.
        }

        action(state);
    }
}
