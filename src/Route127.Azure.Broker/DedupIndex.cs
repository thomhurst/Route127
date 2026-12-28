using System.Runtime.InteropServices;
using Route127.Memory;

namespace Route127.Azure.Broker;

/// <summary>The answer of <see cref="DedupIndex.Add"/>.</summary>
internal enum DedupResult
{
    /// <summary>The id was not known, and is now.</summary>
    Added,

    /// <summary>The id was added before, and its window has not ended.</summary>
    Duplicate,

    /// <summary>The id is not known, and there is no room to remember it.</summary>
    NoRoom,
}

/// <summary>
/// The message ids that one entity has seen within its duplicate detection window. Not thread-safe: every member is called
/// under the entity lock. Times are UTC ticks of the broker clock.
/// </summary>
/// <remarks>
/// <para>
/// A dictionary finds an id, and a circular buffer holds the ids in the order in which they expire. The window is the same
/// for every entry, so that is the order in which they were added.
/// </para>
/// <para>
/// Late removal never gives a wrong answer, because every lookup compares times. The caller removes expired entries with
/// <see cref="RemoveExpired"/>, in steps that are short enough for the entity lock.
/// </para>
/// </remarks>
internal sealed class DedupIndex
{
    /// <summary>
    /// The charge for an entry besides the characters of its id: the string object, and its share of the dictionary and the
    /// buffer just after they have doubled. While a history shrinks, it can use slightly more than this for each entry that is
    /// left, but never more than it was charged for at its peak.
    /// </summary>
    internal const int EntryOverhead = 128;

    // A power of two, so that a mask can wrap a position.
    private const int MinimumCapacity = 4;

    private readonly MemoryBudget _memory;

    // From an id to the position of its entry. Every entry in the buffer is in here, and the other way round.
    private readonly Dictionary<string, long> _positions = new(MinimumCapacity, StringComparer.Ordinal);

    // The entry at a position is in the slot that the mask gives. Positions only go up, except when Undo returns some.
    private Entry[] _entries = new Entry[MinimumCapacity];
    private long _head;
    private long _tail;

    private long _windowTicks;

    // Entries added at this time or before have expired, whatever the window is now. They are always the first ones.
    private long _forgottenTicks = long.MinValue;

    /// <summary>Creates an empty history.</summary>
    /// <param name="window">How long an id is remembered.</param>
    /// <param name="memory">Each entry reserves its charge here, and releases it when it is removed.</param>
    public DedupIndex(TimeSpan window, MemoryBudget memory)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(window, TimeSpan.Zero);
        _windowTicks = window.Ticks;
        _memory = memory;
    }

    /// <summary>The number of stored entries, with the expired ones that are not removed yet.</summary>
    public int Count => _positions.Count;

    /// <summary>The bytes charged for the stored entries.</summary>
    public long SizeInBytes { get; private set; }

    /// <summary>The position of the next id to be added. Read it before adding, to be able to <see cref="Undo"/>.</summary>
    public long NextPosition => _tail;

    /// <summary>
    /// When the next entry expires, or null when there is none. In the past when an expired entry is still stored.
    /// </summary>
    public long? NextExpiryTicks
    {
        get
        {
            if (_head == _tail)
            {
                return null;
            }

            var addedTicks = Slot(_head).AddedTicks;
            return addedTicks <= _forgottenTicks ? _forgottenTicks : addedTicks + _windowTicks;
        }
    }

    /// <summary>The number of entries that fit without a new buffer, for tests.</summary>
    internal int Capacity => _entries.Length;

    /// <summary>The number of ids that fit without a new dictionary, for tests.</summary>
    internal int LookupCapacity => _positions.Capacity;

    /// <summary>Whether an id was added before and its window has not ended. Changes nothing.</summary>
    public bool Contains(string id, long nowTicks) =>
        _positions.TryGetValue(id, out var position) && !IsExpired(Slot(position).AddedTicks, nowTicks);

    /// <summary>Looks an id up, and remembers it from now on when it is not known.</summary>
    /// <remarks>
    /// Removes expired entries only when it needs their room. There are few of them, because the caller also removes them. Remembers and
    /// reserves nothing when there is no memory for a larger buffer.
    /// </remarks>
    /// <param name="id">The id.</param>
    /// <param name="nowTicks">The current time.</param>
    /// <param name="credit">See <see cref="MemoryBudget.TryReserve(long, ForwardingCredit?)"/>.</param>
    /// <param name="isReserved">
    /// Whether the caller has reserved <see cref="ChargeOf"/> for the id already. The entry takes that over when the result is
    /// <see cref="DedupResult.Added"/>. Otherwise the caller releases it.
    /// </param>
    public DedupResult Add(string id, long nowTicks, ForwardingCredit? credit = null, bool isReserved = false)
    {
        ArgumentNullException.ThrowIfNull(id);
        var charge = ChargeOf(id);

        // First, because it can fail. A stored id is a duplicate or takes the place of its expired entry, so only an unknown one needs a
        // larger buffer.
        if (_tail - _head == _entries.Length && !_positions.ContainsKey(id))
        {
            Resize(_entries.Length * 2);
        }

        while (!isReserved && !_memory.TryReserve(charge, credit))
        {
            if (!IsFirstExpired(nowTicks))
            {
                // Nothing is expired, so a stored id is a duplicate.
                return _positions.ContainsKey(id) ? DedupResult.Duplicate : DedupResult.NoRoom;
            }

            _memory.Release(RemoveFirst());
        }

        ref var position = ref CollectionsMarshal.GetValueRefOrAddDefault(_positions, id, out var exists);
        if (!exists)
        {
            position = _tail;
        }
        else if (IsExpired(Slot(position).AddedTicks, nowTicks))
        {
            ReleaseExpired(position);

            // Not through the reference, which is not valid after other changes to the dictionary.
            _positions[id] = _tail;
        }
        else
        {
            if (!isReserved)
            {
                _memory.Release(charge);
            }

            return DedupResult.Duplicate;
        }

        // A clock that was set back must not break the order, or add an entry that already counts as forgotten. The entry then
        // stays longer, by at most the time that the clock was set back.
        var addedTicks = Math.Max(nowTicks, _forgottenTicks + 1);
        if (_head < _tail)
        {
            addedTicks = Math.Max(addedTicks, Slot(_tail - 1).AddedTicks);
        }

        Slot(_tail++) = new Entry(id, addedTicks);
        SizeInBytes += charge;
        return DedupResult.Added;
    }

    /// <summary>Forgets every id that was added since <see cref="NextPosition"/> had the given value.</summary>
    /// <remarks>For a send or batch that is refused after its ids were added. Entries from before are not touched.</remarks>
    public void Undo(long position)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(position, _tail);
        while (_tail > position && _tail > _head)
        {
            ref var last = ref Slot(--_tail);
            _memory.Release(Forget(last.Id));
            last = default;
        }

        Shrink();
    }

    /// <summary>Removes entries that have expired, the oldest first, and returns how many.</summary>
    /// <param name="nowTicks">The current time.</param>
    /// <param name="maximumCount">The most entries to remove in this call.</param>
    public int RemoveExpired(long nowTicks, int maximumCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(maximumCount);
        var removed = 0;
        var charge = 0L;
        while (removed < maximumCount && IsFirstExpired(nowTicks))
        {
            charge += RemoveFirst();
            removed++;
        }

        if (removed > 0)
        {
            _memory.Release(charge);
        }

        return removed;
    }

    /// <summary>
    /// Changes the window for the stored entries too. The ids that a shorter window no longer covers are free at once, and a
    /// longer window does not bring an expired one back.
    /// </summary>
    /// <remarks>
    /// Takes the same short time for any number of entries, because it only moves the time up to which they are forgotten.
    /// <see cref="RemoveExpired"/> then removes them in steps, and <see cref="NextExpiryTicks"/> says that they are due.
    /// </remarks>
    public void SetWindow(TimeSpan window, long nowTicks)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(window, TimeSpan.Zero);
        var shortest = Math.Min(_windowTicks, window.Ticks);
        _forgottenTicks = Math.Max(_forgottenTicks, nowTicks - shortest);
        _windowTicks = window.Ticks;
    }

    /// <summary>Returns the bytes charged for an entry with this id.</summary>
    public static long ChargeOf(string id) => ((long)id.Length * sizeof(char)) + EntryOverhead;

    private ref Entry Slot(long position) => ref _entries[(int)position & (_entries.Length - 1)];

    private bool IsExpired(long addedTicks, long nowTicks) =>
        addedTicks <= _forgottenTicks || addedTicks <= nowTicks - _windowTicks;

    private bool IsFirstExpired(long nowTicks) => _head < _tail && IsExpired(Slot(_head).AddedTicks, nowTicks);

    /// <summary>Removes the first entry, and returns its charge, which the caller releases.</summary>
    private long RemoveFirst()
    {
        ref var first = ref Slot(_head++);
        var charge = Forget(first.Id);
        first = default;
        Shrink();

        return charge;
    }

    /// <summary>Removes an id from the dictionary, and returns its charge, which the caller releases.</summary>
    private long Forget(string id)
    {
        _positions.Remove(id);
        var charge = ChargeOf(id);
        SizeInBytes -= charge;

        return charge;
    }

    /// <summary>Frees the place of an expired entry whose id is about to be added again.</summary>
    /// <remarks>
    /// The first entry takes its place, so that the buffer has no gap. The entries before an expired one have expired too, so
    /// their order no longer matters once all of them count as forgotten.
    /// </remarks>
    private void ReleaseExpired(long position)
    {
        ref var expired = ref Slot(position);
        ref var first = ref Slot(_head);
        _forgottenTicks = Math.Max(_forgottenTicks, expired.AddedTicks);
        var charge = ChargeOf(expired.Id);
        SizeInBytes -= charge;
        _memory.Release(charge);
        if (position != _head)
        {
            expired = first;
            _positions[first.Id] = position;
        }

        first = default;
        _head++;
    }

    /// <summary>Gives memory back when most of it is free.</summary>
    private void Shrink()
    {
        // Halving at a quarter leaves room in both directions, so a count that goes up and down does not resize every time.
        var capacity = _entries.Length;
        while (capacity > MinimumCapacity && _tail - _head <= capacity / 4)
        {
            capacity /= 2;
        }

        if (capacity < _entries.Length)
        {
            try
            {
                Resize(capacity);
            }
            catch (OutOfMemoryException)
            {
                // The caller is in the middle of a change. The next removal tries again.
            }
        }
    }

    private void Resize(int capacity)
    {
        AllocationFaults.BeforeAllocation();
        var entries = new Entry[capacity];
        for (var position = _head; position < _tail; position++)
        {
            entries[(int)position & (capacity - 1)] = Slot(position);
        }

        AllocationFaults.BeforeAllocation();

        // Together, so that the dictionary does not double on its own at another count, and gives its memory back as well.
        if (capacity > _entries.Length)
        {
            _positions.EnsureCapacity(capacity);
        }
        else
        {
            _positions.TrimExcess(capacity);
        }

        _entries = entries;
    }

    private readonly record struct Entry(string Id, long AddedTicks);
}
