namespace Route127.Amqp;

/// <summary>Finds the sections of an encoded message without decoding their contents (part 3, section 3.2).</summary>
public static class SectionScanner
{
    // The order of the sections in the specification.
    private const int HeaderRank = 0;
    private const int MessageAnnotationsRank = 2;
    private const int PropertiesRank = 3;
    private const int ApplicationPropertiesRank = 4;
    private const int BodyRank = 5;
    private const int FooterRank = 6;

    /// <summary>Finds the sections of one complete message.</summary>
    /// <remarks>
    /// Checks the type and size of each section, but nothing inside it. An empty buffer is a message without sections.
    /// </remarks>
    /// <exception cref="AmqpDecodeException">
    /// The bytes are not a sequence of sections, a section is unknown or repeated, or the body is mixed or interrupted by
    /// another section.
    /// </exception>
    public static AmqpMessageLayout Scan(ReadOnlySpan<byte> message)
    {
        AmqpSectionRange header = default;
        AmqpSectionRange deliveryAnnotations = default;
        AmqpSectionRange messageAnnotations = default;
        AmqpSectionRange properties = default;
        AmqpSectionRange applicationProperties = default;
        AmqpSectionRange body = default;
        AmqpSectionRange footer = default;
        var bodyKind = AmqpBodyKind.None;

        var isInOrder = true;
        var lastRank = -1;
        var isBlockInterrupted = false;

        var reader = new AmqpReader(message);
        while (!reader.AtEnd)
        {
            var offset = reader.Consumed;
            var descriptor = reader.ReadDescriptor().Code;
            var type = reader.PeekType();
            reader.Skip();
            var range = new AmqpSectionRange(offset, reader.Consumed - offset);

            int rank;
            switch (descriptor)
            {
                case AmqpDescriptor.DeliveryAnnotations:
                    SetOnce(ref deliveryAnnotations, range, type, AmqpType.Map);

                    // These can be at the start or at the end, but not inside the block that starts with the properties.
                    isBlockInterrupted = lastRank >= PropertiesRank;
                    continue;
                case AmqpDescriptor.Header:
                    SetOnce(ref header, range, type, AmqpType.List);
                    rank = HeaderRank;
                    break;
                case AmqpDescriptor.MessageAnnotations:
                    SetOnce(ref messageAnnotations, range, type, AmqpType.Map);
                    rank = MessageAnnotationsRank;
                    break;
                case AmqpDescriptor.Properties:
                    SetOnce(ref properties, range, type, AmqpType.List);
                    rank = PropertiesRank;
                    break;
                case AmqpDescriptor.ApplicationProperties:
                    SetOnce(ref applicationProperties, range, type, AmqpType.Map);
                    rank = ApplicationPropertiesRank;
                    break;
                case AmqpDescriptor.Data:
                    AddToBody(ref body, ref bodyKind, range, AmqpBodyKind.Data, type, AmqpType.Binary);
                    rank = BodyRank;
                    break;
                case AmqpDescriptor.AmqpSequence:
                    AddToBody(ref body, ref bodyKind, range, AmqpBodyKind.Sequence, type, AmqpType.List);
                    rank = BodyRank;
                    break;
                case AmqpDescriptor.AmqpValue:
                    SetOnce(ref body, range, type, type);
                    bodyKind = AmqpBodyKind.Value;
                    rank = BodyRank;
                    break;
                case AmqpDescriptor.Footer:
                    SetOnce(ref footer, range, type, AmqpType.Map);
                    rank = FooterRank;
                    break;
                default:
                    throw new AmqpDecodeException("The message has an unknown section.");
            }

            isInOrder &= rank >= lastRank && !isBlockInterrupted;
            lastRank = rank;
        }

        return new AmqpMessageLayout
        {
            Header = header,
            DeliveryAnnotations = deliveryAnnotations,
            MessageAnnotations = messageAnnotations,
            Properties = properties,
            ApplicationProperties = applicationProperties,
            Body = body,
            BodyKind = bodyKind,
            Footer = footer,
            IsInOrder = isInOrder,
        };
    }

    /// <summary>Copies a message with its sections in the order of the specification.</summary>
    /// <param name="message">The message.</param>
    /// <param name="layout">The result of <see cref="Scan"/> for the message.</param>
    /// <param name="destination">
    /// Receives the copy, which has the same length as the message. The copy must not overlap the message.
    /// </param>
    /// <returns>The layout of the copy.</returns>
    /// <exception cref="ArgumentException">
    /// The destination is too short or overlaps the message. A layout that belongs to a different message is not detected,
    /// and can give this exception or a wrong copy.
    /// </exception>
    public static AmqpMessageLayout CopyInOrder(
        ReadOnlySpan<byte> message,
        in AmqpMessageLayout layout,
        Span<byte> destination)
    {
        if (destination.Length < message.Length)
        {
            throw new ArgumentException("The destination is shorter than the message.", nameof(destination));
        }

        if (message.Overlaps(destination[..message.Length]))
        {
            // Moving one section could overwrite another before it is copied.
            throw new ArgumentException("The destination overlaps the message.", nameof(destination));
        }

        var position = 0;
        return new AmqpMessageLayout
        {
            Header = Copy(message, layout.Header, destination, ref position),
            DeliveryAnnotations = Copy(message, layout.DeliveryAnnotations, destination, ref position),
            MessageAnnotations = Copy(message, layout.MessageAnnotations, destination, ref position),
            Properties = Copy(message, layout.Properties, destination, ref position),
            ApplicationProperties = Copy(message, layout.ApplicationProperties, destination, ref position),
            Body = Copy(message, layout.Body, destination, ref position),
            BodyKind = layout.BodyKind,
            Footer = Copy(message, layout.Footer, destination, ref position),
            IsInOrder = true,
        };
    }

    private static AmqpSectionRange Copy(
        ReadOnlySpan<byte> message,
        AmqpSectionRange section,
        Span<byte> destination,
        ref int position)
    {
        if (section.IsEmpty)
        {
            return default;
        }

        section.Slice(message).CopyTo(destination[position..]);
        var copy = section with { Offset = position };
        position += section.Length;
        return copy;
    }

    private static void SetOnce(ref AmqpSectionRange section, AmqpSectionRange range, AmqpType type, AmqpType expected)
    {
        CheckType(type, expected);
        if (!section.IsEmpty)
        {
            throw new AmqpDecodeException("The message repeats a section or mixes kinds of body.");
        }

        section = range;
    }

    private static void AddToBody(
        ref AmqpSectionRange body,
        ref AmqpBodyKind bodyKind,
        AmqpSectionRange range,
        AmqpBodyKind kind,
        AmqpType type,
        AmqpType expected)
    {
        CheckType(type, expected);
        if (body.IsEmpty)
        {
            body = range;
            bodyKind = kind;
            return;
        }

        if (bodyKind != kind || body.Offset + body.Length != range.Offset)
        {
            throw new AmqpDecodeException("The message mixes kinds of body or interrupts its body.");
        }

        body = body with { Length = body.Length + range.Length };
    }

    private static void CheckType(AmqpType type, AmqpType expected)
    {
        if (type != expected)
        {
            throw new AmqpDecodeException("A message section has the wrong type.");
        }
    }
}
