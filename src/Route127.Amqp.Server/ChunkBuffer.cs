using System.Buffers;
using Route127.Buffers;

namespace Route127.Amqp.Server;

/// <summary>
/// Collects a message in arrays of one size, so that a large one needs no large array and is never copied as a whole. The arrays are
/// not pooled, because whoever gets the message can keep them. Not thread-safe.
/// </summary>
internal sealed class ChunkBuffer
{
    /// <summary>The size of a chunk. An array of 85,000 bytes or more would be on the large object heap.</summary>
    public const int ChunkSize = 64 * 1024;

    /// <summary>What a chunk costs besides its bytes: the header of the array, and its segment.</summary>
    public const int ChunkOverhead = 24 + 56;

    private readonly List<byte[]> _chunks = [];

    // The bytes in the last chunk.
    private int _lastLength = ChunkSize;

    /// <summary>Returns what the chunks for a content of this length cost. They are counted as a whole, also when the last is not full.</summary>
    public static long GetCharge(long length) => (length + ChunkSize - 1) / ChunkSize * (ChunkSize + ChunkOverhead);

    /// <summary>Copies bytes to the end.</summary>
    public void Append(ReadOnlySpan<byte> bytes)
    {
        while (!bytes.IsEmpty)
        {
            if (_lastLength == ChunkSize)
            {
                _chunks.Add(ContentAllocator.Allocate(ChunkSize));
                _lastLength = 0;
            }

            var count = Math.Min(bytes.Length, ChunkSize - _lastLength);
            bytes[..count].CopyTo(_chunks[^1].AsSpan(_lastLength));
            _lastLength += count;
            bytes = bytes[count..];
        }
    }

    /// <summary>Returns the content, which must not be empty. Nothing is added afterwards.</summary>
    public ReadOnlySequence<byte> ToSequence()
    {
        ContentSegment? first = null;
        ContentSegment? last = null;
        for (var i = 0; i < _chunks.Count; i++)
        {
            last = new ContentSegment(_chunks[i].AsMemory(0, i == _chunks.Count - 1 ? _lastLength : ChunkSize), last);
            first ??= last;
        }

        return new ReadOnlySequence<byte>(first!, 0, last!, last!.Memory.Length);
    }
}
