namespace Route127.Azure.Broker;

/// <summary>A caller that waits for the next available session.</summary>
/// <remarks>
/// It is completed under the entity lock. The caller continues on another thread, so its code never runs under that lock.
/// </remarks>
internal sealed class SessionWaiter() : TaskCompletionSource<BrokerResult<ISessionLock>>(TaskCreationOptions.RunContinuationsAsynchronously)
{
    private Links<SessionWaiter> _waiting;

    /// <summary>Whether it still waits. False as soon as it has a session or an error.</summary>
    public bool IsWaiting => _waiting.IsLinked;

    /// <summary>The links in the list of waiting callers.</summary>
    internal readonly struct Waiting : ILinks<SessionWaiter>
    {
        public static ref Links<SessionWaiter> Of(SessionWaiter item) => ref item._waiting;
    }
}
