using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Route127.Buffers;

namespace Route127.Azure.Broker;

/// <summary>
/// The body and the footer of a message that is not in one block. Immutable, so copies of the message with other properties share
/// one instance.
/// </summary>
/// <remarks>
/// The memory budget counts the chunks once, however many messages share them. Each record, and whatever else is counted for one of
/// these messages, holds them. The first hold takes over what was reserved, and the last one to go gives it back. Any thread can use
/// it without a lock.
/// </remarks>
public sealed class MessageChunks
{
    // One segment, and the header of its array.
    private const int ChunkOverhead = 56 + 24;

    // This object, and what a message with chunks has more than another one.
    private const int FixedOverhead = 56 + 8;

    private readonly ContentSegment _last;
    private int _holders;

    // Used only by the thread that receives the message.
    private bool _isReceived;

    /// <summary>Takes over the memory of a body.</summary>
    /// <param name="body">The body. Nothing may modify or pool its memory afterwards.</param>
    /// <param name="footer">The footer, in a block of its own, or empty.</param>
    public MessageChunks(in ReadOnlySequence<byte> body, ReadOnlyMemory<byte> footer)
    {
        ContentSegment? first = null;
        ContentSegment? last = null;
        var charged = (long)FixedOverhead;
        foreach (var chunk in body)
        {
            Append(chunk);
        }

        Append(footer);
        First = first ?? new ContentSegment(default, previous: null);
        _last = last ?? (ContentSegment)First;
        Length = checked((int)(_last.RunningIndex + _last.Memory.Length));
        Footer = footer;
        ChargedBytes = charged;

        void Append(ReadOnlyMemory<byte> chunk)
        {
            if (chunk.IsEmpty)
            {
                return;
            }

            last = new ContentSegment(chunk, last);
            first ??= last;

            // A chunk that also had other sections keeps its whole array.
            charged += ChunkOverhead + (MemoryMarshal.TryGetArray(chunk, out var array) ? array.Array!.Length : chunk.Length);
        }
    }

    /// <summary>The first chunk. The others follow it.</summary>
    public ReadOnlySequenceSegment<byte> First { get; }

    /// <summary>The number of bytes in all chunks.</summary>
    public int Length { get; }

    /// <summary>The footer, which is also the end of the chunks. Empty when the message has none.</summary>
    public ReadOnlyMemory<byte> Footer { get; }

    /// <summary>The bytes of all chunks.</summary>
    public ReadOnlySequence<byte> Content => new(First, 0, _last, _last.Memory.Length);

    /// <summary>What the chunks cost in the memory budget. More than their length, because it includes their objects.</summary>
    internal long ChargedBytes { get; }

    /// <summary>What the receiver of a message holds, or zero when it holds nothing. Only for the thread that receives the message.</summary>
    internal long ReceivedBytes => _isReceived ? ChargedBytes : 0;

    /// <summary>
    /// Makes the caller the first holder of the chunks of messages that have just arrived. The budget has counted their memory since it
    /// arrived, and goes on without a gap: a send of these messages on this thread does not count the chunks again. Followed by
    /// <see cref="EndReceive"/> after the send.
    /// </summary>
    /// <param name="items">The messages. Those without chunks are ignored.</param>
    /// <param name="memory">The budget.</param>
    /// <param name="counted">What the budget counts for the messages already. The caller no longer owns it.</param>
    public static void BeginReceive(ReadOnlySpan<EnqueueItem> items, MemoryBudget memory, long counted)
    {
        ArgumentNullException.ThrowIfNull(memory);

        var held = 0L;
        foreach (ref readonly var item in items)
        {
            if (item.Message.Chunks is { } chunks)
            {
                chunks._isReceived = true;
                Interlocked.Increment(ref chunks._holders);
                held += chunks.ChargedBytes;
            }
        }

        // In one step, so that nobody else can take the memory in between.
        memory.Add(held - counted);
    }

    /// <summary>Lets go of the chunks after <see cref="BeginReceive"/>. They stay counted when the send has stored their messages.</summary>
    public static void EndReceive(ReadOnlySpan<EnqueueItem> items, MemoryBudget memory)
    {
        ArgumentNullException.ThrowIfNull(memory);

        foreach (ref readonly var item in items)
        {
            if (item.Message?.Chunks is { _isReceived: true } chunks)
            {
                chunks._isReceived = false;
                chunks.Release(memory);
            }
        }
    }

    /// <summary>
    /// Turns the hold of the receiver into a reservation, which the caller owns from now on. For a message that nobody holds until its
    /// transaction ends. Does nothing without such a hold.
    /// </summary>
    internal void TakeReceived()
    {
        if (_isReceived)
        {
            _isReceived = false;
            Interlocked.Decrement(ref _holders);
        }
    }

    /// <summary>Adds a holder.</summary>
    /// <param name="memory">The budget that counts the chunks.</param>
    /// <param name="isReserved">
    /// Whether the caller has reserved <see cref="ChargedBytes"/> for them. If somebody else holds them already, that is given back.
    /// </param>
    /// <remarks>Never inlined, so that small messages do not pay for a larger method.</remarks>
    [MethodImpl(MethodImplOptions.NoInlining)]
    internal void Hold(MemoryBudget memory, bool isReserved)
    {
        var isFirst = Interlocked.Increment(ref _holders) == 1;
        if (isFirst && !isReserved)
        {
            memory.Add(ChargedBytes);
        }
        else if (!isFirst && isReserved)
        {
            memory.Release(ChargedBytes);
        }
    }

    /// <summary>Removes a holder.</summary>
    /// <inheritdoc cref="Hold" path="/remarks"/>
    [MethodImpl(MethodImplOptions.NoInlining)]
    internal void Release(MemoryBudget memory)
    {
        if (Interlocked.Decrement(ref _holders) == 0)
        {
            memory.Release(ChargedBytes);
        }
    }
}
