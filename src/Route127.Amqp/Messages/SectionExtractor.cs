using System.Buffers;

namespace Route127.Amqp;

/// <summary>Separates the body of a message that is not in one block from its other sections.</summary>
public static class SectionExtractor
{
    // The longest symbol of a section has 32 characters. A longer descriptor belongs to no section.
    private const int MaxDescriptorLength = 64;

    // A descriptor of three bytes and an empty binary.
    private const int MaxPlaceholderLength = 5;

    /// <summary>
    /// Copies every section except the body, in the order of the message. A short placeholder replaces the body, so
    /// <see cref="SectionScanner.Scan"/> finds the same sections as in the whole message. A message that is wrong fails in one of
    /// the two.
    /// </summary>
    /// <remarks>
    /// Checks only that each section stays inside the message. <see cref="SectionScanner.Scan"/> does the rest, and must follow,
    /// because <paramref name="body"/> has no meaning when it fails.
    /// </remarks>
    /// <param name="message">The complete message.</param>
    /// <param name="destination">Receives the copy.</param>
    /// <param name="length">The length of the copy.</param>
    /// <param name="body">All sections of the body. Refers to the memory of the message.</param>
    /// <returns>False when the destination is too small.</returns>
    /// <exception cref="AmqpDecodeException">The bytes are not a sequence of sections, or a section is unknown.</exception>
    public static bool TryExtract(
        in ReadOnlySequence<byte> message, Span<byte> destination, out int length, out ReadOnlySequence<byte> body)
    {
        length = 0;
        body = default;
        SequencePosition? bodyStart = null;
        var bodyEnd = message.Start;
        ulong previous = 0;
        Span<byte> descriptorBuffer = stackalloc byte[MaxDescriptorLength];
        Span<byte> placeholder = stackalloc byte[MaxPlaceholderLength];
        var reader = new SequenceReader<byte>(message);
        while (!reader.End)
        {
            var start = reader.Position;
            var descriptor = ReadDescriptor(ref reader, message, descriptorBuffer);
            var type = reader.TryPeek(out var code) ? FormatCode.GetAmqpType(code) : throw DecodeError.Truncated();
            SkipValue(ref reader, depth: 1);

            if (descriptor is AmqpDescriptor.Data or AmqpDescriptor.AmqpSequence or AmqpDescriptor.AmqpValue)
            {
                bodyStart ??= start;
                bodyEnd = reader.Position;
                var writer = new AmqpWriter(placeholder);
                writer.WriteDescriptor(descriptor);
                var canRepeat = true;
                switch (descriptor)
                {
                    case AmqpDescriptor.Data when type == AmqpType.Binary:
                        writer.WriteBinary(default(ReadOnlySpan<byte>));
                        break;
                    case AmqpDescriptor.AmqpSequence when type == AmqpType.List:
                        writer.EndList(writer.BeginList(), 0);
                        break;
                    default:
                        // Any type is right for a value, of which there can be only one. For the others, null is as wrong as this type.
                        writer.WriteNull();
                        canRepeat = false;
                        break;
                }

                // One placeholder is enough for a row of them, so their number does not matter.
                if (descriptor != previous || !canRepeat)
                {
                    var written = (int)writer.BytesWritten;
                    if (written > destination.Length - length)
                    {
                        return false;
                    }

                    placeholder[..written].CopyTo(destination[length..]);
                    length += written;
                }

                previous = descriptor;
                continue;
            }

            if (descriptor is < AmqpDescriptor.Header or > AmqpDescriptor.Footer)
            {
                throw new AmqpDecodeException("The message has an unknown section.");
            }

            previous = descriptor;
            var section = message.Slice(start, reader.Position);
            if (section.Length > destination.Length - length)
            {
                return false;
            }

            section.CopyTo(destination[length..]);
            length += (int)section.Length;
        }

        if (bodyStart is { } first)
        {
            body = message.Slice(first, bodyEnd);
        }

        return true;
    }

    private static ulong ReadDescriptor(ref SequenceReader<byte> reader, in ReadOnlySequence<byte> message, scoped Span<byte> buffer)
    {
        var start = reader.Position;
        if (!reader.TryRead(out var code) || code != FormatCode.Described)
        {
            throw DecodeError.UnexpectedType("a described value");
        }

        SkipValue(ref reader, depth: 1);
        var encoded = message.Slice(start, reader.Position);
        if (encoded.Length > buffer.Length)
        {
            throw new AmqpDecodeException("The message has an unknown section.");
        }

        encoded.CopyTo(buffer);
        return AmqpDescriptor.Peek(buffer[..(int)encoded.Length]).Code;
    }

    /// <summary>Does the same as <see cref="AmqpReader.Skip"/>.</summary>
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
