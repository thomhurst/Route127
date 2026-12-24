using System.Numerics;
using Route127.Memory;

namespace Route127.Azure.Broker;

/// <summary>
/// The slots of <see cref="SlotCount"/> consecutive sequence numbers. Part of <see cref="MessageStore"/>, under the same lock.
/// </summary>
/// <remarks>
/// One old message can keep a segment alive for a long time. The slots are therefore in blocks of <see cref="BlockSize"/>,
/// each allocated when it gets its first message and freed after its last. A segment with one message then costs about
/// 2.9 KB instead of 33 KB.
/// </remarks>
internal sealed class MessageSegment
{
    public const int SlotCount = 1024;
    public const int BlockSize = 64;

    private const int BlockCount = SlotCount / BlockSize;
    private const int StateCount = 5;

    private readonly StoredMessage[]?[] _blocks = new StoredMessage[BlockCount][];

    // The expiry times in UTC ticks, in blocks like those of the messages. Zero for a message that never expires. Null until the
    // first message that expires, so that others cost nothing.
    private long[]?[]? _expiryBlocks;

    // One bitmap per state, one after the other. A block has one word in each. A slot without a bit in any of them is free.
    private readonly ulong[] _bits = new ulong[StateCount * BlockCount];

    /// <summary>The sequence number of the first slot. Changes only while the segment is empty.</summary>
    public long FirstNumber { get; set; }

    /// <summary>The number of messages in any state.</summary>
    public int Count { get; private set; }

    /// <summary>The number of ready messages.</summary>
    public int ReadyCount { get; private set; }

    /// <summary>The slot of a stored message.</summary>
    public ref StoredMessage this[int slot] => ref _blocks[slot / BlockSize]![slot % BlockSize];

    /// <summary>Returns when a stored message expires, in UTC ticks, or <see cref="ExpiryTime.Never"/>.</summary>
    public long GetExpiryTicks(int slot) =>
        _expiryBlocks?[slot / BlockSize]?[slot % BlockSize] is { } ticks and not 0 ? ticks : ExpiryTime.Never;

    /// <summary>Sets when a stored message expires, which is not <see cref="ExpiryTime.Never"/>.</summary>
    /// <param name="slot">The slot.</param>
    /// <param name="expiryTicks">The time in UTC ticks.</param>
    /// <param name="spareBlock">An empty block to use when a new one is needed. Null afterwards if it was used.</param>
    public void SetExpiryTicks(int slot, long expiryTicks, ref long[]? spareBlock)
    {
        ref var block = ref (_expiryBlocks ??= new long[BlockCount][])[slot / BlockSize];
        if (block is null)
        {
            block = spareBlock ?? new long[BlockSize];
            spareBlock = null;
        }

        block[slot % BlockSize] = expiryTicks;
    }

    /// <summary>Gets the memory for one call of <see cref="SetExpiryTicks"/>, so that it cannot fail.</summary>
    /// <param name="slot">The slot.</param>
    /// <param name="spareBlock">The block for that call. Receives a new one when the slot needs it and there is none.</param>
    public void ReserveExpiry(int slot, ref long[]? spareBlock)
    {
        if (_expiryBlocks is null)
        {
            AllocationFaults.BeforeAllocation();
            _expiryBlocks = new long[BlockCount][];
        }

        if (_expiryBlocks[slot / BlockSize] is null && spareBlock is null)
        {
            AllocationFaults.BeforeAllocation();
            spareBlock = new long[BlockSize];
        }
    }

    /// <summary>Whether a message can be stored in a slot without a new block.</summary>
    public bool HasBlock(int slot) => _blocks[slot / BlockSize] is not null;

    /// <summary>Stores a message in a free slot.</summary>
    /// <param name="slot">The slot.</param>
    /// <param name="message">The message.</param>
    /// <param name="state">Its first state.</param>
    /// <param name="spareBlock">An empty block to use when a new one is needed. Null afterwards if it was used.</param>
    public void Add(int slot, in StoredMessage message, StoredState state, ref StoredMessage[]? spareBlock)
    {
        ref var block = ref _blocks[slot / BlockSize];
        if (block is null)
        {
            block = spareBlock ?? new StoredMessage[BlockSize];
            spareBlock = null;
        }

        block[slot % BlockSize] = message;
        SetBit(slot, state);
        Count++;
    }

    /// <summary>Removes a message.</summary>
    /// <param name="slot">The slot of the message.</param>
    /// <param name="state">Its current state.</param>
    /// <param name="spareBlock">Receives the block of the message if that is now empty and there is no spare one.</param>
    /// <param name="spareExpiryBlock">The same for the block of its expiry time.</param>
    public void Remove(int slot, StoredState state, ref StoredMessage[]? spareBlock, ref long[]? spareExpiryBlock)
    {
        ref var block = ref _blocks[slot / BlockSize];
        block![slot % BlockSize] = default;
        ClearBit(slot, state);
        Count--;

        if (OccupiedWord(slot / BlockSize) == 0)
        {
            spareBlock ??= block;
            block = null;
        }

        if (_expiryBlocks is not null)
        {
            RemoveExpiry(_expiryBlocks, slot, ref spareExpiryBlock);
        }
    }

    /// <summary>Moves a message from one state to another.</summary>
    public void ChangeState(int slot, StoredState from, StoredState to)
    {
        ClearBit(slot, from);
        SetBit(slot, to);
    }

    /// <summary>Returns the state of a slot, or false when it is free.</summary>
    public bool TryGetState(int slot, out StoredState state)
    {
        for (var candidate = 0; candidate < StateCount; candidate++)
        {
            if ((_bits[(candidate * BlockCount) + (slot / BlockSize)] & Mask(slot)) != 0)
            {
                state = (StoredState)candidate;
                return true;
            }
        }

        state = default;
        return false;
    }

    /// <summary>Returns the first ready slot at or after a slot, or -1.</summary>
    public int FindReady(int fromSlot)
    {
        var word = fromSlot / BlockSize;
        var bits = ReadyWord(word) & (ulong.MaxValue << (fromSlot % BlockSize));
        while (bits == 0)
        {
            if (++word == BlockCount)
            {
                return -1;
            }

            bits = ReadyWord(word);
        }

        return (word * BlockSize) + BitOperations.TrailingZeroCount(bits);
    }

    /// <summary>Returns the first slot with a message in any state at or after a slot, or -1.</summary>
    public int FindOccupied(int fromSlot)
    {
        var word = fromSlot / BlockSize;
        var bits = OccupiedWord(word) & (ulong.MaxValue << (fromSlot % BlockSize));
        while (bits == 0)
        {
            if (++word == BlockCount)
            {
                return -1;
            }

            bits = OccupiedWord(word);
        }

        return (word * BlockSize) + BitOperations.TrailingZeroCount(bits);
    }

    private void RemoveExpiry(long[]?[] blocks, int slot, ref long[]? spareBlock)
    {
        ref var block = ref blocks[slot / BlockSize];
        if (block is null)
        {
            return;
        }

        block[slot % BlockSize] = 0;
        if (OccupiedWord(slot / BlockSize) == 0)
        {
            spareBlock ??= block;
            block = null;
        }
    }

    private static ulong Mask(int slot) => 1UL << (slot % BlockSize);

    private ulong ReadyWord(int block) => _bits[((int)StoredState.Ready * BlockCount) + block];

    private ulong OccupiedWord(int block) =>
        _bits[block] | _bits[BlockCount + block] | _bits[(2 * BlockCount) + block] | _bits[(3 * BlockCount) + block]
        | _bits[(4 * BlockCount) + block];

    private void SetBit(int slot, StoredState state)
    {
        _bits[((int)state * BlockCount) + (slot / BlockSize)] |= Mask(slot);
        if (state == StoredState.Ready)
        {
            ReadyCount++;
        }
    }

    private void ClearBit(int slot, StoredState state)
    {
        _bits[((int)state * BlockCount) + (slot / BlockSize)] &= ~Mask(slot);
        if (state == StoredState.Ready)
        {
            ReadyCount--;
        }
    }
}
