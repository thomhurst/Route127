namespace Route127.Azure.Broker;

/// <summary>The segments of a <see cref="MessageStore"/> in ascending order. Under the same lock.</summary>
/// <remarks>
/// A circular buffer. Messages mostly leave from the front, and a list would then move every remaining segment for each one
/// that is freed. It also gives memory back after a peak, which a list does not.
/// </remarks>
internal sealed class SegmentList
{
    private const int MinimumCapacity = 4;

    // The length is a power of two, so that a mask can wrap a position.
    private MessageSegment?[] _items = new MessageSegment?[MinimumCapacity];
    private int _head;

    /// <summary>The number of segments.</summary>
    public int Count { get; private set; }

    /// <summary>The number of segments that fit without a new array.</summary>
    public int Capacity => _items.Length;

    /// <summary>The segment at a position, counted from the first one.</summary>
    public MessageSegment this[int position]
    {
        get
        {
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual((uint)position, (uint)Count, nameof(position));
            return Slot(position)!;
        }
    }

    /// <summary>Adds a segment at the end.</summary>
    public void Add(MessageSegment segment)
    {
        if (Count == _items.Length)
        {
            Resize(_items.Length * 2);
        }

        Slot(Count++) = segment;
    }

    /// <summary>Adds a segment before the one at a position. Moves the segments after it.</summary>
    public void Insert(int position, MessageSegment segment)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan((uint)position, (uint)Count, nameof(position));
        Add(segment);
        for (var i = Count - 1; i > position; i--)
        {
            Slot(i) = Slot(i - 1);
        }

        Slot(position) = segment;
    }

    /// <summary>Removes the segment at a position. Moves the segments on the shorter side of it, so none at either end.</summary>
    public void RemoveAt(int position)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual((uint)position, (uint)Count, nameof(position));
        if (position < Count / 2)
        {
            for (var i = position; i > 0; i--)
            {
                Slot(i) = Slot(i - 1);
            }

            Slot(0) = null;
            _head = (_head + 1) & (_items.Length - 1);
        }
        else
        {
            for (var i = position; i < Count - 1; i++)
            {
                Slot(i) = Slot(i + 1);
            }

            Slot(Count - 1) = null;
        }

        Count--;

        // Halving at a quarter leaves room in both directions, so a count that goes up and down does not resize every time.
        if (_items.Length > MinimumCapacity && Count <= _items.Length / 4)
        {
            Resize(_items.Length / 2);
        }
    }

    private ref MessageSegment? Slot(int position) => ref _items[(_head + position) & (_items.Length - 1)];

    private void Resize(int capacity)
    {
        var items = new MessageSegment?[capacity];
        for (var i = 0; i < Count; i++)
        {
            items[i] = Slot(i);
        }

        _items = items;
        _head = 0;
    }
}
