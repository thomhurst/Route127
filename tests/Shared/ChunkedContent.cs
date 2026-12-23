using System.Buffers;

namespace Route127.Tests.Shared;

/// <summary>Creates content that is not in one block, as a large message has it.</summary>
internal static class ChunkedContent
{
    /// <summary>A chunk of this size is not on the large object heap, which starts at 85,000 bytes.</summary>
    public const int ChunkSize = 80 * 1024;

    /// <summary>Copies bytes into chunks of one size. The last one has the rest.</summary>
    public static ReadOnlySequence<byte> Split(ReadOnlySpan<byte> bytes, int chunkSize) => Split(bytes, chunkSize, chunkSize);

    /// <summary>Copies bytes into chunks of one size, of which the first has another one.</summary>
    public static ReadOnlySequence<byte> Split(ReadOnlySpan<byte> bytes, int firstSize, int chunkSize)
    {
        Segment? first = null;
        Segment? last = null;
        for (var start = 0; start < bytes.Length; start += last.Memory.Length)
        {
            var size = Math.Min(first is null ? firstSize : chunkSize, bytes.Length - start);
            last = new Segment(bytes.Slice(start, size).ToArray(), last);
            first ??= last;
        }

        return first is null ? ReadOnlySequence<byte>.Empty : new ReadOnlySequence<byte>(first, 0, last!, last!.Memory.Length);
    }

    /// <summary>Creates chunks of <see cref="ChunkSize"/> without ever having one array for all of them.</summary>
    /// <param name="start">The first bytes.</param>
    /// <param name="length">The number of bytes after them. Each has another value than those near it.</param>
    public static ReadOnlySequence<byte> Create(ReadOnlySpan<byte> start, int length)
    {
        var total = start.Length + length;
        Segment? first = null;
        Segment? last = null;
        for (var position = 0; position < total; position += ChunkSize)
        {
            var chunk = new byte[Math.Min(ChunkSize, total - position)];
            for (var i = 0; i < chunk.Length; i++)
            {
                chunk[i] = GetByte(position + i);
            }

            if (position < start.Length)
            {
                start[position..Math.Min(start.Length, position + chunk.Length)].CopyTo(chunk);
            }

            last = new Segment(chunk, last);
            first ??= last;
        }

        return first is null ? ReadOnlySequence<byte>.Empty : new ReadOnlySequence<byte>(first, 0, last!, last!.Memory.Length);
    }

    /// <summary>Returns bytes that show when a part of them is missing, repeated or in another place.</summary>
    public static byte[] CreateBytes(int length)
    {
        var bytes = new byte[length];
        for (var i = 0; i < length; i++)
        {
            bytes[i] = GetByte(i);
        }

        return bytes;
    }

    // The second part differs between chunks, whose sizes are multiples of 256.
    private static byte GetByte(int index) => (byte)(index ^ (index >> 8) * 31 ^ (index >> 16) * 17);

    private sealed class Segment : ReadOnlySequenceSegment<byte>
    {
        public Segment(byte[] bytes, Segment? previous)
        {
            Memory = bytes;
            if (previous is not null)
            {
                RunningIndex = previous.RunningIndex + previous.Memory.Length;
                previous.Next = this;
            }
        }
    }
}
