using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Route127.Memory;

namespace Route127.Amqp.Server.Links;

/// <summary>A delivery that one side still has to settle.</summary>
internal struct TrackedDelivery
{
    private readonly TagBytes _tag;
    private readonly byte _tagLength;

    public TrackedDelivery(Link link, ReadOnlySpan<byte> tag)
    {
        Link = link;
        _tagLength = (byte)tag.Length;
        tag.CopyTo(_tag);
    }

    public readonly Link Link { get; }

    /// <summary>Whether the client has given its outcome. The delivery stays here until one side settles it.</summary>
    public bool HasOutcome { get; set; }

    [UnscopedRef]
    public readonly ReadOnlySpan<byte> Tag => ((ReadOnlySpan<byte>)_tag)[.._tagLength];

    [InlineArray(ConnectionOutbox.MaxTagLength)]
    private struct TagBytes
    {
        private byte _first;
    }
}

/// <summary>The unsettled deliveries of one AMQP session in one direction. All members need the outbox lock.</summary>
/// <remarks>
/// This is a dictionary and not a ring buffer over the ids. A client can leave a few deliveries unsettled for ever, for
/// example when their message lock has expired, and a ring buffer would grow with every delivery after them. The ids of
/// incoming deliveries come from the client, which can choose any.
/// </remarks>
/// <param name="total">The deliveries of all sessions of the connection in this direction.</param>
internal sealed class DeliveryTracker(UnsettledTotal total)
{
    /// <summary>
    /// A table up to this size is kept when it is empty, so that a client with a usual prefetch count causes no garbage. All
    /// tables of the connection share <see cref="UnsettledTotal.MaxSparseCapacity"/> for that.
    /// </summary>
    public const int KeptCapacity = 1024;

    /// <summary>A table up to this size is always kept while a link uses it. A size that a dictionary can have.</summary>
    public const int SmallCapacity = 7;

    // Null until the first delivery, and again after Reset. So giving up a table needs no memory.
    private Dictionary<uint, TrackedDelivery>? _deliveries;

    // The part of UnsettledTotal.SparseCapacity that belongs to this table: its size, or zero.
    private int _sparseCapacity;

    // The ids of the deliveries whose link ended before they had an outcome are in this range. Ids in between can have been
    // settled, so it can only be too wide. One range and not a list, so that closed links cost no memory.
    private bool _hasLost;
    private uint _firstLost;
    private uint _lastLost;

    // The chain of UnsettledTotal.FirstUntrimmed. In both directions, so that a table that is given up can leave it at once.
    private DeliveryTracker? _previousUntrimmed;
    private DeliveryTracker? _nextUntrimmed;
    private bool _isUntrimmed;

    /// <summary>The next table in the chain of <see cref="UnsettledTotal.FirstUntrimmed"/>. For tests.</summary>
    internal DeliveryTracker? NextUntrimmed => _nextUntrimmed;

    public int Count => _deliveries?.Count ?? 0;

    /// <summary>The number of deliveries for which there is memory.</summary>
    public int Capacity => _deliveries?.Capacity ?? 0;

    /// <summary>Adds a delivery. It replaces one with the same id, which only a client that repeats an id can cause.</summary>
    public void Add(uint id, Link link, ReadOnlySpan<byte> tag)
    {
        AllocationFaults.BeforeAllocation();
        var deliveries = _deliveries ??= [];
        ref var entry = ref CollectionsMarshal.GetValueRefOrAddDefault(deliveries, id, out var exists);
        if (exists)
        {
            entry.Link.TrackedDeliveries--;
        }
        else
        {
            total.Change(1);
            if (_sparseCapacity > 0 && deliveries.Count >= deliveries.Capacity / 4)
            {
                SetSparseCapacity(0);
            }
        }

        entry = new TrackedDelivery(link, tag);
        link.TrackedDeliveries++;
    }

    /// <summary>
    /// Notes that the client has given its outcome for a delivery, and removes the delivery if the client has settled it.
    /// Returns false when the delivery is not here or already had an outcome, so that each one is handled once.
    /// </summary>
    public bool TryTakeOutcome(uint id, bool settled, out TrackedDelivery delivery)
    {
        if (_deliveries is null)
        {
            delivery = default;
            return false;
        }

        ref var entry = ref CollectionsMarshal.GetValueRefOrNullRef(_deliveries, id);
        if (Unsafe.IsNullRef(ref entry))
        {
            delivery = default;
            return false;
        }

        delivery = entry;
        entry.HasOutcome = true;
        if (settled)
        {
            Remove(id, delivery.Link);
        }

        return !delivery.HasOutcome;
    }

    /// <summary>Removes a delivery if it belongs to the link. Returns whether it did.</summary>
    public bool Remove(uint id, Link link)
    {
        if (_deliveries is null || !_deliveries.TryGetValue(id, out var delivery) || delivery.Link != link)
        {
            return false;
        }

        _deliveries.Remove(id);
        link.TrackedDeliveries--;
        total.Change(-1);
        Shrink(_deliveries);
        RetryTrim();
        return true;
    }

    public void RemoveAll(Link link)
    {
        if (_deliveries is null or { Count: 0 })
        {
            // The last link of a session can end long before the session.
            Reset();
            return;
        }

        if (link.TrackedDeliveries == 0)
        {
            return;
        }

        var before = _deliveries.Count;
        foreach (var (id, delivery) in _deliveries)
        {
            if (delivery.Link == link)
            {
                NoteLost(id, delivery);
                _deliveries.Remove(id);
            }
        }

        link.TrackedDeliveries = 0;
        total.Change(_deliveries.Count - before);
        if (_deliveries.Count == 0)
        {
            Reset();
        }
        else
        {
            Shrink(_deliveries);
        }

        RetryTrim();
    }

    public void Clear()
    {
        if (_deliveries is not null)
        {
            foreach (var (id, delivery) in _deliveries)
            {
                NoteLost(id, delivery);
            }

            total.Change(-_deliveries.Count);
        }

        Reset();
    }

    /// <summary>Notes that nobody can handle an outcome for a delivery, because its link has ended.</summary>
    public void NoteLost(uint id)
    {
        // Ids wrap around, so only their difference tells which one is older.
        if (!_hasLost || unchecked((int)(id - _firstLost)) < 0)
        {
            _firstLost = id;
        }

        if (!_hasLost || unchecked((int)(id - _lastLost)) > 0)
        {
            _lastLost = id;
        }

        _hasLost = true;
    }

    /// <summary>
    /// Whether an outcome for the deliveries from <paramref name="first"/> to <paramref name="first"/> + <paramref name="distance"/>
    /// is lost for one of them, because its link has ended. Never false when one is lost. Can be true for a delivery that was settled,
    /// when older and newer ones were lost.
    /// </summary>
    public bool IsAnyLost(uint first, uint distance)
    {
        if (!_hasLost)
        {
            return false;
        }

        // The part that both ranges have.
        var lost = unchecked(_lastLost - _firstLost);
        var skipped = unchecked(first - _firstLost);
        if (skipped <= lost)
        {
            lost -= skipped;
        }
        else
        {
            skipped = unchecked(_firstLost - first);
            if (skipped > distance)
            {
                return false;
            }

            first = _firstLost;
            distance -= skipped;
        }

        distance = Math.Min(distance, lost);
        if (_deliveries is null || distance >= (uint)_deliveries.Count)
        {
            // More ids than there are deliveries.
            return true;
        }

        for (var offset = 0u; offset <= distance; offset++)
        {
            if (!_deliveries.ContainsKey(unchecked(first + offset)))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Finds the deliveries from <paramref name="first"/> to <paramref name="first"/> + <paramref name="distance"/>. The cost
    /// depends on the number of deliveries here and not on the size of the range.
    /// </summary>
    /// <returns>Their distances from the first id, not sorted, in an array of the shared pool.</returns>
    public ArraySegment<uint> FindRange(uint first, uint distance)
    {
        if (_deliveries is null)
        {
            return ArraySegment<uint>.Empty;
        }

        var found = ArrayPool<uint>.Shared.Rent(_deliveries.Count);
        var count = 0;
        foreach (var id in _deliveries.Keys)
        {
            var offset = unchecked(id - first);
            if (offset <= distance)
            {
                found[count++] = offset;
            }
        }

        return new ArraySegment<uint>(found, 0, count);
    }

    private void NoteLost(uint id, in TrackedDelivery delivery)
    {
        // The endpoint already has the outcome of the others.
        if (!delivery.HasOutcome)
        {
            NoteLost(id);
        }
    }

    /// <summary>Forgets the table. Not for each message, because the next delivery needs a new one.</summary>
    private void Reset()
    {
        SetSparseCapacity(0);
        _deliveries = null;

        // The session can have ended, and the chain would keep this object for as long as there is no memory.
        LeaveUntrimmed();
    }

    // A dictionary never gives memory back by itself. A client could otherwise fill one session after the other, and what it has
    // settled would stay in memory without being counted. Half of the new table is free, so this does not repeat soon.
    private void Shrink(Dictionary<uint, TrackedDelivery> deliveries)
    {
        var capacity = deliveries.Capacity;
        if (capacity <= SmallCapacity || deliveries.Count >= capacity / 4)
        {
            return;
        }

        if (capacity > KeptCapacity)
        {
            TryTrim(deliveries, Math.Max(deliveries.Count * 2, KeptCapacity / 2));
            capacity = deliveries.Capacity;
            if (deliveries.Count >= capacity / 4)
            {
                SetSparseCapacity(0);
                return;
            }
        }

        // The usual case: the table was sparse before, and nothing has changed.
        if (capacity == _sparseCapacity && total.SparseCapacity <= UnsettledTotal.MaxSparseCapacity)
        {
            return;
        }

        if (total.SparseCapacity - _sparseCapacity + capacity <= UnsettledTotal.MaxSparseCapacity)
        {
            SetSparseCapacity(capacity);
            return;
        }

        if (TryTrim(deliveries, Math.Max(deliveries.Count * 2, SmallCapacity)))
        {
            SetSparseCapacity(0);
            return;
        }

        // It is still there, so it still counts. The other tables of the connection then keep less.
        SetSparseCapacity(capacity);
        JoinUntrimmed();
    }

    private void JoinUntrimmed()
    {
        if (_isUntrimmed)
        {
            return;
        }

        _isUntrimmed = true;
        _nextUntrimmed = total.FirstUntrimmed;
        if (_nextUntrimmed is not null)
        {
            _nextUntrimmed._previousUntrimmed = this;
        }

        total.FirstUntrimmed = this;
    }

    private void LeaveUntrimmed()
    {
        if (!_isUntrimmed)
        {
            return;
        }

        if (_previousUntrimmed is null)
        {
            total.FirstUntrimmed = _nextUntrimmed;
        }
        else
        {
            _previousUntrimmed._nextUntrimmed = _nextUntrimmed;
        }

        if (_nextUntrimmed is not null)
        {
            _nextUntrimmed._previousUntrimmed = _previousUntrimmed;
        }

        _previousUntrimmed = null;
        _nextUntrimmed = null;
        _isUntrimmed = false;
    }

    /// <summary>
    /// Makes one table of the connection smaller that had no memory for that before. Its own session can be idle, so each removal in
    /// any session does this. When there is still no memory, the table notes itself again.
    /// </summary>
    private void RetryTrim()
    {
        if (total.FirstUntrimmed is not { } other)
        {
            return;
        }

        other.LeaveUntrimmed();
        if (other._deliveries is { } deliveries)
        {
            other.Shrink(deliveries);
        }
    }

    /// <summary>Makes a table smaller. Returns false when there was no memory for that. The large table does the same.</summary>
    private static bool TryTrim(Dictionary<uint, TrackedDelivery> deliveries, int capacity)
    {
        try
        {
            AllocationFaults.BeforeAllocation();
            deliveries.TrimExcess(capacity);
            return true;
        }
        catch (OutOfMemoryException)
        {
            return false;
        }
    }

    private void SetSparseCapacity(int capacity)
    {
        total.SparseCapacity += capacity - _sparseCapacity;
        _sparseCapacity = capacity;
    }
}
