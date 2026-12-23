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
