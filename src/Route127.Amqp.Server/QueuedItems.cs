using System.Diagnostics;

namespace Route127.Amqp.Server;

/// <summary>
/// The memory of the items in all <see cref="TransferQueue"/>s of one connection. Each queue is a chain through one shared array,
/// so an empty queue keeps no memory, however many deliveries it had.
/// </summary>
/// <remarks>Not thread-safe: <see cref="ConnectionOutbox"/> guards it with its lock.</remarks>
internal sealed class QueuedItems
{
    /// <summary>
    /// An array up to this size is kept when all queues are empty, so that a client with a usual load causes no garbage. It has
    /// room for all deliveries that the outbox accepts.
    /// </summary>
    public const int KeptCapacity = 1024;

    private const int MinCapacity = 4;

    // Ends the chain of free slots.
    private const int None = -1;

    private Slot[] _slots = [];
    private int _free = None;

    // The slots from here on have not been used since all queues were empty.
    private int _unused;

    /// <summary>The number of items in all queues.</summary>
    public int Count { get; private set; }

    /// <summary>The number of items for which there is memory.</summary>
    public int Capacity => _slots.Length;

    /// <summary>Adds an item to the end of a queue.</summary>
    public void Enqueue(TransferQueue queue, in TransferQueue.Item item)
    {
        int index;
        if (_free != None)
        {
            index = _free;
            _free = _slots[index].Next;
        }
        else
        {
            if (_unused == _slots.Length)
            {
                Array.Resize(ref _slots, Math.Max(MinCapacity, 2 * _slots.Length));
            }

            index = _unused++;
        }

        _slots[index] = new Slot { Item = item, Next = None };
        if (queue.ItemCount == 0)
        {
            queue.FirstItem = index;
        }
        else
        {
            _slots[queue.LastItem].Next = index;
        }

        queue.LastItem = index;
        queue.ItemCount++;
        Count++;
    }

    /// <summary>Gets the first item of a queue. Returns false when the queue is empty.</summary>
    public bool TryPeek(TransferQueue queue, out TransferQueue.Item item)
    {
        if (queue.ItemCount == 0)
        {
            item = default;
            return false;
        }

        item = _slots[queue.FirstItem].Item;
        return true;
    }

    /// <summary>Removes the first item of a queue that is not empty.</summary>
    public void Dequeue(TransferQueue queue)
    {
        Debug.Assert(queue.ItemCount > 0, "The queue is empty.");
        var index = queue.FirstItem;
        queue.FirstItem = _slots[index].Next;
        queue.ItemCount--;
        Count--;

        // Also releases the payload.
        _slots[index] = new Slot { Next = _free };
        _free = index;
        if (Count > 0)
        {
            return;
        }

        _free = None;
        _unused = 0;
        if (_slots.Length > KeptCapacity)
        {
            _slots = [];
        }
    }

    /// <summary>One item, and the index of the next one in the same queue or of the next free slot.</summary>
    internal struct Slot
    {
        public TransferQueue.Item Item;
        public int Next;
    }
}
