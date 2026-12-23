using System.Buffers;

namespace Route127.Amqp;

/// <summary>Reads encoded values that are not in one block. <see cref="AmqpReader"/> does the same for one block.</summary>
/// <remarks>Checks sizes, but not what is inside a value that it skips.</remarks>
public static class AmqpSequence
{
    /// <summary>Moves behind the next value. Does the same as <see cref="AmqpReader.Skip"/>.</summary>
    /// <exception cref="AmqpDecodeException">The value is not complete, or has an unknown type.</exception>
    public static void Skip(ref SequenceReader<byte> reader) => SkipValue(ref reader, depth: 1);

    /// <summary>Returns the type of the next value.</summary>
    /// <exception cref="AmqpDecodeException">There is no value, or it has an unknown type.</exception>
    public static AmqpType PeekType(in SequenceReader<byte> reader) =>
        reader.TryPeek(out var code) ? FormatCode.GetAmqpType(code) : throw DecodeError.Truncated();

    /// <summary>Returns the next value, encoded, and moves behind it.</summary>
    /// <exception cref="AmqpDecodeException">The value is not complete, or has an unknown type.</exception>
    public static ReadOnlySequence<byte> ReadEncoded(ref SequenceReader<byte> reader)
    {
        var start = reader.Position;
        Skip(ref reader);
        return reader.Sequence.Slice(start, reader.Position);
    }

    /// <summary>Returns the content of the next value, which must be binary, a list or a map, and moves behind it.</summary>
    /// <param name="reader">The reader.</param>
    /// <param name="count">For a list its elements, for a map its keys and values together, and zero for binary.</param>
    /// <exception cref="AmqpDecodeException">The value is not complete, or has another type.</exception>
    public static ReadOnlySequence<byte> ReadContent(ref SequenceReader<byte> reader, out int count)
    {
        count = 0;
        var type = PeekType(reader);
        if (type is not (AmqpType.Binary or AmqpType.List or AmqpType.Map))
        {
            throw DecodeError.UnexpectedType("binary, a list or a map");
        }

        var content = new SequenceReader<byte>(ReadEncoded(ref reader));
        content.TryRead(out var code);
        var isLong = FormatCode.GetWidth(code) == FormatCode.Variable32;
        if (code == FormatCode.List0)
        {
            return default;
        }

        // The size was checked when the value was read.
        content.Advance(isLong ? sizeof(int) : sizeof(byte));
        if (type != AmqpType.Binary)
        {
            byte shortCount = 0;
            if (isLong ? !content.TryReadBigEndian(out count) || count < 0 : !content.TryRead(out shortCount))
            {
                throw DecodeError.Truncated();
            }

            count = isLong ? count : shortCount;
        }

        return content.UnreadSequence;
    }

    private static void SkipValue(ref SequenceReader<byte> reader, int depth)
    {
        byte code;
        while (true)
        {
            if (!reader.TryRead(out code))
            {
                throw DecodeError.Truncated();
            }

            if (code != FormatCode.Described)
            {
                break;
            }

            // The limit also bounds the recursion, which happens for a descriptor that is itself described.
            if (++depth > AmqpLimits.MaxDepth)
            {
                throw DecodeError.TooDeep();
            }

            SkipValue(ref reader, depth);
        }

        long width = FormatCode.GetWidth(code);
        if (width == FormatCode.Variable8)
        {
            width = reader.TryRead(out var size) ? size : throw DecodeError.Truncated();
        }
        else if (width == FormatCode.Variable32)
        {
            width = reader.TryReadBigEndian(out int size) ? (uint)size : throw DecodeError.Truncated();
        }
        else if (width > reader.Remaining)
        {
            throw DecodeError.Truncated();
        }

        if (width > reader.Remaining)
        {
            throw DecodeError.SizeTooLarge();
        }

        reader.Advance(width);
    }
}
