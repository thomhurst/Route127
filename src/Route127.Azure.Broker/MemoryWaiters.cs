namespace Route127.Azure.Broker;

/// <summary>The forwarders of one broker that wait for memory. Wakes them when the <see cref="MemoryBudget"/> has room again.</summary>
/// <remarks>
/// It has a lock of its own, because memory can be freed under any entity lock. It takes no other lock while it holds that one.
/// Each hop has its own list, because later hops have room again before the first one does. Waking the others too would let attempts
/// that fail wake each other.
/// </remarks>
/// <param name="tryQueue">
/// Runs this on another thread, because memory can be freed under an entity lock. Returns false when there is no memory for that.
/// </param>
internal sealed class MemoryWaiters(Func<IThreadPoolWorkItem, bool> tryQueue) : IThreadPoolWorkItem
{
    private readonly Lock _lock = new();
    private readonly Hop[] _hops = [.. Enumerable.Range(0, Forwarding.MaxHops).Select(static _ => new Hop())];

    /// <summary>Changes each time that memory returns for a hop. Read it before an attempt, and pass it to <see cref="Add"/>.</summary>
    public int GetVersion(int hop) => Volatile.Read(ref _hops[hop - 1].Version);

    /// <summary>
    /// Adds a forwarder, unless it is in the list already. Returns false when memory returned since the version was read, so that it
    /// should try again at once. It is in the list in both cases. Can be called under an entity lock.
    /// </summary>
    public bool Add(Forwarder forwarder, int hop, int version)
    {
        lock (_lock)
        {
            var list = _hops[hop - 1];
            list.Waiting.Add(forwarder);

            return list.Version == version;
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
            // It can be in several: the timer ends a wait without a change here, and its next message can have other hops.
            foreach (var list in _hops)
            {
                list.Waiting.Remove(forwarder);
            }
        }
    }

    /// <summary>Has the forwarders that wait for this hop woken soon. Can be called under an entity lock.</summary>
    public void OnRoomReturned(int hop)
    {
        lock (_lock)
        {
            var list = _hops[hop - 1];
            Volatile.Write(ref list.Version, list.Version + 1);
            if (list.Waiting.Count == 0)
            {
                return;
            }

            list.HasRoom = true;
        }

        // If this fails, the timer of each forwarder still wakes it.
        tryQueue(this);
    }

    /// <summary>
    /// Wakes the forwarders that wait now and whose hop has room. One that has to wait again comes back for the next time.
    /// </summary>
    public void Execute()
    {
        foreach (var list in _hops)
        {
            HashSet<Forwarder> woken;
            try
            {
                lock (_lock)
                {
                    if (!list.HasRoom)
                    {
                        continue;
                    }

                    // The set first, so that nothing has changed when there is no memory for it.
                    HashSet<Forwarder> empty = [];
                    list.HasRoom = false;
                    woken = list.Waiting;
                    list.Waiting = empty;
                }
            }
            catch (OutOfMemoryException)
            {
                // An exception here would end the process. The timer of each forwarder still wakes it.
                return;
            }

            foreach (var forwarder in woken)
            {
                forwarder.OnMemoryReturned();
            }
        }
    }

    /// <summary>The forwarders whose next message makes the same hop. Changes under the lock.</summary>
    private sealed class Hop
    {
        public HashSet<Forwarder> Waiting = [];
        public int Version;

        /// <summary>Whether <see cref="Execute"/> has to wake them.</summary>
        public bool HasRoom;
    }
}
