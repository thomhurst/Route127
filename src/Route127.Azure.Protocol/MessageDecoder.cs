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
    // Enough for the properties of most messages. Larger ones use an array.
    private const int MaxStackLength = 512;

    /// <summary>
    /// Copies a message without its delivery annotations and without the annotations that only the broker may set.
    /// </summary>
    /// <remarks>
    /// Checks everything that the broker reads later. The body and footer pass through it unread, so only their type and
    /// size are checked. A generated id is not in <see cref="SendOptions.MessageId"/>, because no other message can have it.
    /// </remarks>
    /// <param name="payload">The encoded message. Not used after the call returns.</param>
    /// <param name="addMissingId">Whether a message without an id gets a new one.</param>
    /// <param name="item">The message and the values that the broker acts on.</param>
    /// <param name="error">The reason why the message cannot be decoded, or the default value.</param>
    /// <returns>False when the message cannot be decoded.</returns>
    public static bool TryDecode(ReadOnlySpan<byte> payload, bool addMissingId, out EnqueueItem item, out MessageDecodeError error)
    {
        try
        {
            error = Decode(payload, addMissingId, out item);
        }
        catch (AmqpDecodeException exception)
        {
            item = default;
            error = MessageDecodeError.InvalidAmqp(exception.Message);
        }

        return error.IsSuccess;
    }

    /// <summary>
    /// Decodes a message. Reads all of it before it checks a limit, so that invalid AMQP is always reported as such.
    /// </summary>
    /// <exception cref="AmqpDecodeException">The message is not valid AMQP.</exception>
    private static MessageDecodeError Decode(ReadOnlySpan<byte> payload, bool addMissingId, out EnqueueItem item)
    {
        item = default;
        var layout = SectionScanner.Scan(payload);
        uint? headerTimeToLive = null;
        if (!layout.Header.IsEmpty)
        {
            headerTimeToLive = AmqpMessageHeader.Decode(layout.Header.Slice(payload)).TimeToLive;
        }

        var annotations = FilterAnnotations(layout.MessageAnnotations.Slice(payload), out var annotationCount, out var partitionKey, out var scheduledTime);

        string? messageId = null;
        var messageIdLength = 0;
        string? sessionId = null;
        long? creationTime = null;
        long? absoluteExpiryTime = null;
        if (!layout.Properties.IsEmpty)
        {
            var properties = AmqpMessageProperties.Decode(layout.Properties.Slice(payload));
            MessageIdText.Validate(properties.CorrelationId);
            messageId = MessageIdText.Read(properties.MessageId, out messageIdLength);
            sessionId = PropertyValueCodec.ToText(properties.GroupId);
            creationTime = properties.CreationTime;
            absoluteExpiryTime = properties.AbsoluteExpiryTime;
        }

        var applicationPropertyCount = 0;
        if (!layout.ApplicationProperties.IsEmpty)
        {
            var section = layout.ApplicationProperties.Slice(payload);
            AmqpReader.Validate(section);
            applicationPropertyCount = new AmqpMapReader(section).Count;
        }

        var error = MessageLimits.CheckIdentifiers(messageIdLength, sessionId, partitionKey);
        error = error.IsSuccess ? MessageLimits.CheckAnnotations(annotationCount) : error;
        error = error.IsSuccess ? MessageLimits.CheckApplicationProperties(applicationPropertyCount) : error;
        if (!error.IsSuccess)
        {
            return error;
        }

        scoped var propertiesSection = layout.Properties.Slice(payload);
        if (addMissingId && messageId is null)
        {
            var maxLength = GeneratedMessageId.GetMaxLength(propertiesSection);
            var buffer = maxLength <= MaxStackLength ? stackalloc byte[MaxStackLength] : new byte[maxLength];
            propertiesSection = buffer[..GeneratedMessageId.AddTo(propertiesSection, buffer)];
        }

        // The broker takes null for a message that never expires.
        var timeToLive = MessageTimeToLive.Get(headerTimeToLive, creationTime, absoluteExpiryTime);
        item = new EnqueueItem(
            Copy(payload, layout, annotations, propertiesSection),
            new SendOptions
            {
                MessageId = messageId,
                SessionId = sessionId,
                PartitionKey = partitionKey,
                TimeToLive = timeToLive == MessageTimeToLive.Never ? null : timeToLive,
                ScheduledEnqueueTime = scheduledTime,
            });
        return default;
    }

    /// <summary>
    /// Returns the message annotations without those of the broker. This is the original section when there is nothing to
    /// drop, and empty when nothing is left.
    /// </summary>
    private static ReadOnlySpan<byte> FilterAnnotations(
        ReadOnlySpan<byte> section, out int kept, out string? partitionKey, out DateTimeOffset? scheduledTime)
    {
        kept = 0;
        partitionKey = null;
        scheduledTime = null;
        if (section.IsEmpty)
        {
            return section;
        }

        AmqpReader.Validate(section);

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
            else if (scheduledTime is null && annotations.KeyEquals(MessageAnnotationNames.ScheduledEnqueueTime))
            {
                var value = new AmqpReader(annotations.Value);
                scheduledTime = value.TryReadNull() ? null : AmqpTimestamp.ToDateTime(value.ReadTimestamp());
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

    private static EncodedMessage Copy(
        ReadOnlySpan<byte> payload, in AmqpMessageLayout layout, ReadOnlySpan<byte> annotations, scoped ReadOnlySpan<byte> properties)
    {
        var bytes = GC.AllocateUninitializedArray<byte>(
            layout.Header.Length + annotations.Length + properties.Length + layout.ApplicationProperties.Length
            + layout.Body.Length + layout.Footer.Length);
        var position = 0;
        var sections = new MessageSections(
            Header: Append(layout.Header.Slice(payload), bytes, ref position),
            MessageAnnotations: Append(annotations, bytes, ref position),
            Properties: Append(properties, bytes, ref position),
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
