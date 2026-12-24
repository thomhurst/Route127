using System.IO.Pipelines;

namespace Route127.Testing;

/// <summary>Runs the work of a pipe on the thread pool, but has no memory for a work item when a test says so.</summary>
public sealed class FailingPipeScheduler : PipeScheduler
{
    private int _failsNext;
    private int _failures;

    /// <summary>How many work items got lost.</summary>
    public int Failures => Volatile.Read(ref _failures);

    /// <summary>Lets only the next work item fail.</summary>
    public void FailNext() => Volatile.Write(ref _failsNext, 1);

    public override void Schedule(Action<object?> action, object? state)
    {
        if (Interlocked.Exchange(ref _failsNext, 0) == 1)
        {
            Interlocked.Increment(ref _failures);
            throw new OutOfMemoryException();
        }

        ThreadPool.Schedule(action, state);
    }
}
