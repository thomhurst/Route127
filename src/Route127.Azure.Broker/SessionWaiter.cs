using Route127.Memory;

namespace Route127.Azure.Broker;

/// <summary>A caller that waits for the next available session.</summary>
/// <remarks>
/// Its wait ends under the entity lock. The caller continues on the thread pool, so its code never runs under that lock. The task cannot
/// do that by itself: without memory for the work item, it would forget who waits for it.
/// </remarks>
internal sealed class SessionWaiter : IThreadPoolWorkItem
{
    private readonly TaskCompletionSource<BrokerResult<ISessionLock>> _completion = new();
    private BrokerResult<ISessionLock> _result;
    private Links<SessionWaiter> _waiting;
    private bool _isEnded;

    /// <summary>Ends with the result, some time after <see cref="End"/>.</summary>
    public Task<BrokerResult<ISessionLock>> Task => _completion.Task;

    /// <summary>Whether it still waits. False as soon as it has a session or an error. Read under the entity lock.</summary>
    public bool IsWaiting => !_isEnded;

    /// <summary>Notes the result. Called once, under the entity lock, and followed by <see cref="TryContinue"/>.</summary>
    public void End(BrokerResult<ISessionLock> result)
    {
        _result = result;
        _isEnded = true;
    }

    /// <summary>
    /// Lets the caller continue on another thread. Returns false when there was no memory for that, and can then be called again.
    /// </summary>
    public bool TryContinue()
    {
        try
        {
            AllocationFaults.BeforeAllocation();
            ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);

            return true;
        }
        catch (OutOfMemoryException)
        {
            return false;
        }
    }

    void IThreadPoolWorkItem.Execute() => _completion.SetResult(_result);

    /// <summary>The links in the list of waiting callers, or of those that could not continue.</summary>
    internal readonly struct Waiting : ILinks<SessionWaiter>
    {
        public static ref Links<SessionWaiter> Of(SessionWaiter item) => ref item._waiting;
    }
}
