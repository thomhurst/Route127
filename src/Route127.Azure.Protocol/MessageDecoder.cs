using System.Diagnostics.CodeAnalysis;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>Turns the bytes of one AMQP message into the message that the broker stores.</summary>
/// <remarks>
/// The stored bytes hold the header, message annotations, properties, application properties, body and footer in this order
/// and without gaps. <see cref="MessageEncoder"/> and <see cref="MessageRewriter"/> depend on that.
/// </remarks>
internal static class MessageDecoder
{
    /// <summary>
    /// Copies a message without its delivery annotations and without the annotations that only the broker may set.
    /// </summary>
    /// <remarks>
    /// Checks everything that the broker reads later. The body and footer pass through it unread, so only their type and
    /// size are checked.
    /// </remarks>
    /// <param name="payload">The encoded message. Not used after the call returns.</param>
    /// <param name="item">The message and the values that the broker acts on.</param>
    /// <param name="error">The reason why the message cannot be decoded. Contains no values from the message.</param>
    /// <returns>False when the message cannot be decoded.</returns>
    public static bool TryDecode(ReadOnlySpan<byte> payload, out EnqueueItem item, [NotNullWhen(false)] out string? error)
    {
        try
        {
            item = Decode(payload);
            error = null;
            return true;
        }
        catch (AmqpDecodeException exception)
        {
            item = default;
            error = exception.Message;
            return false;
        }
    }

    private static EnqueueItem Decode(ReadOnlySpan<byte> payload)
    {
        var layout = SectionScanner.Scan(payload);
        if (!layout.Header.IsEmpty)
        {
            AmqpMessageHeader.Decode(layout.Header.Slice(payload));
        }

        var annotations = FilterAnnotations(layout.MessageAnnotations.Slice(payload), out var partitionKey);

        string? messageId = null;
        string? sessionId = null;
        if (!layout.Properties.IsEmpty)
        {
            var properties = AmqpMessageProperties.Decode(layout.Properties.Slice(payload));
            MessageIdText.Validate(properties.CorrelationId);
            messageId = MessageIdText.Read(properties.MessageId);
            sessionId = PropertyValueCodec.ToText(properties.GroupId);
        }

        if (!layout.ApplicationProperties.IsEmpty)
        {
            AmqpReader.Validate(layout.ApplicationProperties.Slice(payload));
        }

        return new EnqueueItem(
            Copy(payload, layout, annotations),
            new SendOptions { MessageId = messageId, SessionId = sessionId, PartitionKey = partitionKey });
    }

    /// <summary>
    /// Returns the message annotations without those of the broker. This is the original section when there is nothing to
    /// drop, and empty when nothing is left.
    /// </summary>
    private static ReadOnlySpan<byte> FilterAnnotations(ReadOnlySpan<byte> section, out string? partitionKey)
    {
        partitionKey = null;
        if (section.IsEmpty)
        {
            return section;
        }

        AmqpReader.Validate(section);

        var kept = 0;
        var annotations = new AmqpMapReader(section);
        while (annotations.MoveNext())
        {
            if (MessageAnnotationNames.IsBrokerOwned(annotations.Key))
            {
                continue;
            }

            kept++;
            if (partitionKey is null && annotations.KeyEquals(MessageAnnotationNames.PartitionKey))
            {
                var value = new AmqpReader(annotations.Value);
                partitionKey = value.TryReadNull() ? null : value.ReadString();
            }
        }

        if (kept == annotations.Count)
        {
            return section;
        }

        return kept == 0 ? default : RemoveBrokerOwned(section, kept);
    }

    private static ReadOnlySpan<byte> RemoveBrokerOwned(ReadOnlySpan<byte> section, int kept)
    {
        // Only a message that was received before and is sent again gets here. The result is always shorter.
        var buffer = new byte[section.Length];
        var writer = new AmqpWriter(buffer);
        writer.WriteDescriptor(AmqpDescriptor.MessageAnnotations);
        var map = writer.BeginMap();
        var annotations = new AmqpMapReader(section);
        while (annotations.MoveNext())
        {
            if (!MessageAnnotationNames.IsBrokerOwned(annotations.Key))
            {
                writer.WriteEncoded(annotations.Key);
                writer.WriteEncoded(annotations.Value);
            }
        }

        writer.EndMap(map, kept);
        return buffer.AsSpan(0, (int)writer.BytesWritten);
    }

    private static EncodedMessage Copy(ReadOnlySpan<byte> payload, in AmqpMessageLayout layout, ReadOnlySpan<byte> annotations)
    {
        var bytes = GC.AllocateUninitializedArray<byte>(
            layout.Header.Length + annotations.Length + layout.Properties.Length + layout.ApplicationProperties.Length
            + layout.Body.Length + layout.Footer.Length);
        var position = 0;
        var sections = new MessageSections(
            Header: Append(layout.Header.Slice(payload), bytes, ref position),
            MessageAnnotations: Append(annotations, bytes, ref position),
            Properties: Append(layout.Properties.Slice(payload), bytes, ref position),
            ApplicationProperties: Append(layout.ApplicationProperties.Slice(payload), bytes, ref position),
            Body: Append(layout.Body.Slice(payload), bytes, ref position),
            Footer: Append(layout.Footer.Slice(payload), bytes, ref position));
        return new EncodedMessage(bytes, sections);
    }

    private static SectionRange Append(ReadOnlySpan<byte> section, Span<byte> destination, ref int position)
    {
        section.CopyTo(destination[position..]);
        var range = new SectionRange(position, section.Length);
        position += section.Length;
        return range;
    }
}
