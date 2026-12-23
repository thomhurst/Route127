namespace Route127.Azure.Broker;

/// <summary>The forwarders of one broker that wait for memory. Wakes them when the <see cref="MemoryBudget"/> has room again.</summary>
/// <remarks>
/// It has a lock of its own, because memory can be freed under any entity lock. It takes no other lock while it holds that one.
/// </remarks>
/// <param name="queue">Runs this on another thread, because memory can be freed under an entity lock.</param>
internal sealed class MemoryWaiters(Action<IThreadPoolWorkItem> queue) : IThreadPoolWorkItem
{
    private readonly Lock _lock = new();
    private HashSet<Forwarder> _waiting = [];
    private int _version;

    /// <summary>Changes each time that memory returns. Read it before an attempt, and pass it to <see cref="Add"/>.</summary>
    public int Version => Volatile.Read(ref _version);

    /// <summary>
    /// Adds a forwarder, unless it is in the list already. Returns false when memory returned since the version was read, so that it
    /// should try again at once. It is in the list in both cases. Can be called under an entity lock.
    /// </summary>
    public bool Add(Forwarder forwarder, int version)
    {
        lock (_lock)
        {
            _waiting.Add(forwarder);

            return _version == version;
        }
    }

    /// <summary>
    /// Forgets a forwarder. Usage can stay above the limit for ever, and the list would keep a deleted source in memory for as long.
    /// Can be called under an entity lock.
    /// </summary>
    public void Remove(Forwarder forwarder)
    {
        lock (_lock)
        {
            _waiting.Remove(forwarder);
        }
    }

    /// <summary>Has the forwarders woken soon. Can be called under an entity lock.</summary>
    public void OnRoomReturned()
    {
        lock (_lock)
        {
            Volatile.Write(ref _version, _version + 1);
            if (_waiting.Count == 0)
            {
                return;
            }
        }

        queue(this);
    }

    /// <summary>Wakes the forwarders that wait now. One that has to wait again comes back for the next time.</summary>
    public void Execute()
    {
        HashSet<Forwarder> woken;
        lock (_lock)
        {
            woken = _waiting;
            _waiting = [];
        }

        foreach (var forwarder in woken)
        {
            forwarder.OnMemoryReturned();
        }
    }
}
