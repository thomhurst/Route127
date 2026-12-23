using System.Buffers;

namespace Route127.Buffers;

/// <summary>One piece of content that is not in one block. This file is compiled into every library that needs it.</summary>
internal sealed class ContentSegment : ReadOnlySequenceSegment<byte>
{
    /// <summary>Creates a piece.</summary>
    /// <param name="memory">The bytes.</param>
    /// <param name="previous">The piece before it, or null for the first one.</param>
    public ContentSegment(ReadOnlyMemory<byte> memory, ContentSegment? previous)
    {
        Memory = memory;
        if (previous is not null)
        {
            RunningIndex = previous.RunningIndex + previous.Memory.Length;
            previous.Next = this;
        }
    }
}
