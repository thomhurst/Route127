using System.Diagnostics.CodeAnalysis;
using Route127.Memory;

namespace Route127.Azure.Broker;

/// <summary>The lock of one message.</summary>
/// <param name="SequenceNumber">The number of the message.</param>
/// <param name="EndTicks">When the lock ends, in UTC ticks. It is valid before this time, and no longer at it.</param>
internal readonly record struct MessageLock(long SequenceNumber, long EndTicks);

/// <summary>
/// The message locks of one entity. Not thread-safe: every member is called under the entity lock, except
/// <see cref="UpdateTimer"/>.
/// </summary>
/// <remarks>
/// The ends of the locks are in a heap. They normally arrive in ascending order, and adding then costs one comparison, as in a
/// plain queue. The heap also handles a shorter lock duration and a clock that is set back, where a new lock ends first.
/// Settling or renewing a lock leaves its entry in the heap as a stale one, because finding it would need a search.
/// <para>
/// A member that runs out of memory has changed nothing. There is always room for the suspended locks to resume, so
/// <see cref="Resume"/> and <see cref="Remove"/> never fail.
/// </para>
/// </remarks>
internal sealed class LockTracker
{
    /// <summary>The number of heap entries that is always allowed, whatever the number of locks.</summary>
    public const int MinimumEntries = 64;

    // Memory for this many locks is never given back, so that a consumer with a common prefetch count does not allocate it
    // again and again.
    private const int KeptLocks = 256;

    private readonly Dictionary<Guid, MessageLock> _locks = [];
    private readonly LockTimer _timer;

    // The locks that do not end while a transaction has a settlement for them. Null until the first one.
    private Dictionary<Guid, SuspendedLock>? _suspended;

    // The second heap is empty. Dropping the stale entries moves the others into it, so that it needs no new memory.
    private PriorityQueue<Guid, LockEnd> _ends = new();
    private PriorityQueue<Guid, LockEnd> _spareEnds = new();

    // When the timer has to ring for something else than the end of a lock, in UTC ticks.
    private long _retryTicks = LockTimer.Never;

    /// <summary>Creates a tracker without locks.</summary>
    /// <param name="clock">The broker clock.</param>
    /// <param name="onDue">Called without a lock when a lock may have ended. It has to end with <see cref="RestartTimer"/>.</param>
    /// <param name="retries">Tries again when there is no memory for the timer. Null is only for tests.</param>
    public LockTracker(TimeProvider clock, Action onDue, TimerRetries? retries = null) => _timer = new LockTimer(clock, onDue, retries);

    /// <summary>The number of locks, with the suspended ones and those that ended but were not taken yet.</summary>
    public int Count => _locks.Count + (_suspended?.Count ?? 0);

    /// <summary>The number of heap entries, with the stale ones, for tests.</summary>
    internal int EntryCount => _ends.Count;

    /// <summary>The number of locks and heap entries that fit without new memory, for tests.</summary>
    internal int Capacity => _locks.Capacity + _ends.Capacity + _spareEnds.Capacity;

    /// <summary>Gets the memory for more locks, so that <see cref="Add"/> cannot fail for them.</summary>
    public void Reserve(int count = 1)
    {
        Room.Ensure(_locks, Count + count);
        ReserveEnds(count);
    }

    /// <summary>Adds a lock.</summary>
    /// <param name="token">Its token.</param>
    /// <param name="added">The lock.</param>
    /// <param name="following">How many more locks the caller adds, for which it has called <see cref="Reserve"/>.</param>
    public void Add(Guid token, in MessageLock added, int following = 0)
    {
        Reserve();
        _locks.Add(token, added);
        AddEnd(token, added, following);
    }

    /// <summary>Finds a lock that is not suspended, also one that ended but was not taken yet.</summary>
    public bool TryGet(Guid token, out MessageLock found) => _locks.TryGetValue(token, out found);

    /// <summary>Whether a lock is suspended.</summary>
    public bool IsSuspended(Guid token) => _suspended is not null && _suspended.ContainsKey(token);

    /// <summary>Keeps a lock from ending until <see cref="Resume"/>.</summary>
    public void Suspend(Guid token)
    {
        ReserveSuspension();
        _locks.Remove(token, out var found);
        _suspended.Add(token, new SuspendedLock(found, HasEntry: true));
    }

    /// <summary>Gets the memory for one more suspended lock, so that <see cref="Suspend"/> cannot fail.</summary>
    [MemberNotNull(nameof(_suspended))]
    public void ReserveSuspension()
    {
        if (_suspended is null)
        {
            AllocationFaults.BeforeAllocation();
            _suspended = [];
        }

        Room.Ensure(_suspended, _suspended.Count + 1);

        // The heap can drop the entry meanwhile, and the lock then needs another one when it resumes.
        ReserveEnds(1);
    }

    /// <summary>
    /// Lets a suspended lock end again, and returns it. Its time can be over already: the timer then rings at once. Needs no memory.
    /// </summary>
    public MessageLock Resume(Guid token)
    {
        _suspended!.Remove(token, out var suspended);
        var (resumed, hasEntry) = suspended;
        _locks.Add(token, resumed);
        if (!hasEntry)
        {
            AddEnd(token, resumed);
        }
        else if (resumed.EndTicks < _timer.RequestedTicks)
        {
            _timer.Request(resumed.EndTicks);
        }

        return resumed;
    }

    /// <summary>Changes the end of a lock, also of a suspended one.</summary>
    public void Renew(Guid token, long endTicks)
    {
        if (_suspended is not null && _suspended.TryGetValue(token, out var suspended))
        {
            if (suspended.Lock.EndTicks != endTicks)
            {
                _suspended[token] = new SuspendedLock(suspended.Lock with { EndTicks = endTicks }, HasEntry: false);
            }

            return;
        }

        var renewed = _locks[token] with { EndTicks = endTicks };
        if (renewed != _locks[token])
        {
            ReserveEnds(1);
            _locks[token] = renewed;
            AddEnd(token, renewed);
        }
    }

    /// <summary>Removes a lock. Does not scan, except once in a while to drop the stale heap entries.</summary>
    /// <remarks>
    /// Leaves the timer as it is, also when this was the last lock. With one message at a time, the timer would otherwise be set
    /// and stopped for each message. It rings once more at most, and then stays off until the next lock.
    /// </remarks>
    public void Remove(Guid token)
    {
        if (!_locks.Remove(token))
        {
            _suspended?.Remove(token);
        }

        if (Count == 0)
        {
            _ends.Clear();
        }

        LimitMemory();
    }

    /// <summary>Removes every lock and stops the timer, because the entity is deleted.</summary>
    public void Clear()
    {
        _locks.Clear();
        _suspended = null;
        _ends.Clear();
        _retryTicks = LockTimer.Never;
        if (_timer.RequestedTicks != LockTimer.Never)
        {
            _timer.Request(LockTimer.Never);
        }

        LimitMemory();
    }

    /// <summary>
    /// Finds the lock that ended first. Returns false when none has ended. The caller makes the message available, and then calls
    /// <see cref="Remove"/>. When the first step fails, the lock is therefore found again.
    /// </summary>
    public bool TryGetEnded(long nowTicks, out Guid token, out long sequenceNumber)
    {
        if (TryGetFirstEnd(out token, out var end) && end.Ticks <= nowTicks)
        {
            sequenceNumber = end.SequenceNumber;
            return true;
        }

        sequenceNumber = 0;
        return false;
    }

    /// <summary>
    /// Sets the timer again after it rang, or leaves it off when nothing is locked. It may ring too early, because settling a
    /// lock does not change it.
    /// </summary>
    public void RestartTimer() => _timer.Request(Math.Min(TryGetFirstEnd(out _, out var end) ? end.Ticks : LockTimer.Never, _retryTicks));

    /// <summary>
    /// Lets the timer ring at a time at which no lock has to end, because something had no memory. Stays until <see cref="EndRetry"/>.
    /// </summary>
    public void RetryAt(long ticks)
    {
        _retryTicks = ticks;
        if (ticks < _timer.RequestedTicks)
        {
            _timer.Request(ticks);
        }
    }

    /// <summary>Forgets <see cref="RetryAt"/>, before the caller tries again. The timer can still ring for it, which does nothing.</summary>
    public void EndRetry() => _retryTicks = LockTimer.Never;

    /// <summary>Passes a change to the timer. Every call that can change a lock ends with it, after releasing the entity lock.</summary>
    public void UpdateTimer() => _timer.Apply();

    private void ReserveEnds(int count)
    {
        // One for each suspended lock, whether it still has an entry or not.
        var needed = _ends.Count + (_suspended?.Count ?? 0) + count;
        if (needed > _ends.Capacity)
        {
            AllocationFaults.BeforeAllocation();
            _ends.EnsureCapacity(needed);
        }
    }

    /// <summary>Adds the entry for a lock. There is room for it.</summary>
    private void AddEnd(Guid token, in MessageLock added, int following = 0)
    {
        _ends.Enqueue(token, new LockEnd(added.EndTicks, added.SequenceNumber));
        LimitMemory(following);
        if (added.EndTicks < _timer.RequestedTicks)
        {
            _timer.Request(added.EndTicks);
        }
    }

    private bool TryGetFirstEnd(out Guid token, out LockEnd end)
    {
        while (_ends.TryPeek(out token, out end))
        {
            if (IsCurrent(token, end))
            {
                return true;
            }

            _ends.Dequeue();
            OnEntryDropped(token, end);
        }

        return false;
    }

    /// <summary>Remembers that a suspended lock needs a new heap entry when it resumes, so that it never has two.</summary>
    private void OnEntryDropped(Guid token, in LockEnd end)
    {
        if (_suspended is { Count: > 0 } && _suspended.TryGetValue(token, out var suspended) && suspended.Lock.EndTicks == end.Ticks)
        {
            _suspended[token] = suspended with { HasEntry = false };
        }
    }

    private bool IsCurrent(Guid token, in LockEnd end) => _locks.TryGetValue(token, out var found) && found.EndTicks == end.Ticks;

    /// <summary>
    /// Keeps at least half of the heap entries current, and gives memory back after a peak. Each scan follows at least as many
    /// changes as it reads entries, so on average each lock pays for a constant number of heap operations. Without the memory for
    /// that, everything stays as it is until the next change.
    /// </summary>
    /// <param name="following">The number of locks for which room has to stay.</param>
    private void LimitMemory(int following = 0)
    {
        try
        {
            if (_ends.Count > (2 * Count) + MinimumEntries)
            {
                DropStaleEntries(following);
            }

            if (_suspended is { Count: 0, Capacity: > KeptLocks })
            {
                _suspended = null;
            }

            var enough = Math.Max(Count + following, KeptLocks);
            if (_locks.Capacity > 8 * enough)
            {
                AllocationFaults.BeforeAllocation();
                _locks.TrimExcess(2 * enough);
            }

            if (_spareEnds.Capacity > 16 * enough)
            {
                AllocationFaults.BeforeAllocation();
                _spareEnds.TrimExcess();
            }

            // This leaves no room, so it waits while somebody needs some.
            if (_ends.Capacity > 16 * enough && following == 0 && _suspended is not { Count: > 0 })
            {
                AllocationFaults.BeforeAllocation();
                _ends.TrimExcess();
            }
        }
        catch (OutOfMemoryException)
        {
            // Each step changes nothing when it fails, except that this heap can have a part of the entries.
            _spareEnds.Clear();
        }
    }

    private void DropStaleEntries(int following)
    {
        AllocationFaults.BeforeAllocation();
        foreach (var (token, end) in _ends.UnorderedItems)
        {
            if (IsCurrent(token, end))
            {
                _spareEnds.Enqueue(token, end);
            }
        }

        AllocationFaults.BeforeAllocation();
        _spareEnds.EnsureCapacity(_spareEnds.Count + (_suspended?.Count ?? 0) + following);

        // Nothing fails from here on.
        if (_suspended is { Count: > 0 })
        {
            foreach (var (token, end) in _ends.UnorderedItems)
            {
                OnEntryDropped(token, end);
            }
        }

        _ends.Clear();
        (_ends, _spareEnds) = (_spareEnds, _ends);
    }

    /// <summary>A lock that does not end for now.</summary>
    /// <param name="Lock">The lock.</param>
    /// <param name="HasEntry">Whether the heap still has the entry for its end.</param>
    private readonly record struct SuspendedLock(MessageLock Lock, bool HasEntry);

    /// <summary>When a lock ends. Locks that end together keep the order of their messages.</summary>
    private readonly record struct LockEnd(long Ticks, long SequenceNumber) : IComparable<LockEnd>
    {
        public int CompareTo(LockEnd other) =>
            Ticks != other.Ticks ? Ticks.CompareTo(other.Ticks) : SequenceNumber.CompareTo(other.SequenceNumber);
    }
}
