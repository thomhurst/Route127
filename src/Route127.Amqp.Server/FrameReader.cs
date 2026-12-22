using System.Buffers;
using System.Buffers.Binary;

namespace Route127.Amqp.Server;

/// <summary>The type of a frame (part 2, section 2.3.1, and part 5, section 5.3.1).</summary>
internal enum FrameType : byte
{
    Amqp = 0,
    Sasl = 1,
}

/// <summary>The fixed part of a frame after it has been checked.</summary>
/// <param name="Size">The size of the whole frame in bytes.</param>
/// <param name="BodyOffset">The position of the body, after the header and the extended header.</param>
/// <param name="Type">What the body contains.</param>
/// <param name="Channel">The channel. It has no meaning for SASL.</param>
internal readonly record struct FrameHeader(int Size, int BodyOffset, FrameType Type, ushort Channel)
{
    public int BodyLength => Size - BodyOffset;
}

/// <summary>Finds frames in the bytes from a client.</summary>
internal static class FrameReader
{
    public const int HeaderSize = 8;

    /// <summary>
    /// Reads the header of the next frame. Returns false when more bytes are needed. A problem is reported as soon as the
    /// header is there, so the body of a frame that is too large is never collected.
    /// </summary>
    /// <param name="buffer">The bytes that are available.</param>
    /// <param name="maxFrameSize">The largest frame that we accept.</param>
    /// <param name="header">The header of a valid frame, also when its body is not complete yet.</param>
    /// <param name="problem">Why the frame is invalid, or null.</param>
    /// <returns>Whether the whole frame is in the buffer, or invalid.</returns>
    public static bool TryRead(in ReadOnlySequence<byte> buffer, int maxFrameSize, out FrameHeader header, out string? problem)
    {
        header = default;
        problem = null;

        Span<byte> copy = stackalloc byte[HeaderSize];
        scoped var bytes = buffer.FirstSpan;
        if (bytes.Length < HeaderSize)
        {
            if (buffer.Length < HeaderSize)
            {
                return false;
            }

            buffer.Slice(0, HeaderSize).CopyTo(copy);
            bytes = copy;
        }

        var size = BinaryPrimitives.ReadUInt32BigEndian(bytes);
        var bodyOffset = bytes[4] * 4;
        var type = bytes[5];
        if (size < HeaderSize)
        {
            problem = "The frame size is below 8.";
        }
        else if (size > maxFrameSize)
        {
            problem = "The frame is larger than the maximum frame size.";
        }
        else if (bodyOffset < HeaderSize || bodyOffset > size)
        {
            problem = "The data offset of the frame is invalid.";
        }
        else if (type > (byte)FrameType.Sasl)
        {
            problem = "The frame type is unknown.";
        }

        if (problem is not null)
        {
            return true;
        }

        header = new FrameHeader((int)size, bodyOffset, (FrameType)type, BinaryPrimitives.ReadUInt16BigEndian(bytes[6..]));
        return buffer.Length >= size;
    }
}
