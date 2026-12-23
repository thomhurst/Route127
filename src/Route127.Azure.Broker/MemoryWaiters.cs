using System.Collections.Concurrent;

namespace Route127.Azure.Broker;

/// <summary>The forwarders of one broker that wait for memory. Wakes them when the <see cref="MemoryBudget"/> has room again.</summary>
/// <param name="queue">Runs this on another thread, because memory can be freed under an entity lock.</param>
internal sealed class MemoryWaiters(Action<IThreadPoolWorkItem> queue) : IThreadPoolWorkItem
{
    private readonly ConcurrentQueue<Forwarder> _waiting = new();
    private int _version;

    /// <summary>Changes each time that memory returns. Read it before an attempt, and pass it to <see cref="Add"/>.</summary>
    public int Version => Volatile.Read(ref _version);

    /// <summary>
    /// Adds a forwarder, which must not be in the list already. Returns false when memory returned since the version was read, so
    /// that it should try again at once. It is in the list in both cases.
    /// </summary>
    public bool Add(Forwarder forwarder, int version)
    {
        _waiting.Enqueue(forwarder);

        return IsCurrent(version);
    }

    /// <summary>Whether no memory has returned since the version was read.</summary>
    public bool IsCurrent(int version)
    {
        // Pairs with OnRoomReturned: either that sees the new entry, or this sees the new version.
        Interlocked.MemoryBarrier();

        return Version == version;
    }

    /// <summary>Has the forwarders woken soon. Can be called under an entity lock.</summary>
    public void OnRoomReturned()
    {
        Interlocked.Increment(ref _version);
        if (!_waiting.IsEmpty)
        {
            queue(this);
        }
    }

    /// <summary>Wakes the forwarders that wait now. One that has to wait again comes back for the next time.</summary>
    public void Execute()
    {
        for (var count = _waiting.Count; count > 0 && _waiting.TryDequeue(out var forwarder); count--)
        {
            forwarder.OnMemoryReturned();
        }
    }
}
