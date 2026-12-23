using System.Text;
using Route127.Amqp;
using Route127.Azure.Broker;
using Route127.Buffers;

namespace Route127.Azure.Protocol;

/// <summary>Turns the bytes of one AMQP message into the message that the broker stores.</summary>
/// <remarks>
/// The stored bytes hold the header, delivery annotations, message annotations, properties, application properties, body and
/// footer in this order and without gaps. <see cref="MessageEncoder"/> and <see cref="MessageRewriter"/> depend on that. No two
/// application properties have names that differ only in case.
/// </remarks>
internal static class MessageDecoder
{
    // Enough for the properties of most messages. Larger ones use an array.
    private const int MaxStackLength = 512;

    /// <summary>
    /// Copies a message without the annotations that only the broker may set, and with one application property for names that
    /// differ only in case.
    /// </summary>
    /// <remarks>
    /// Checks everything that the broker reads later. The body passes through it unread, and the footer apart from the type of
    /// its keys, so only their type and size are checked. A generated id is not in <see cref="SendOptions.MessageId"/>, because no other message can have it.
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

        var deliveryAnnotations = FilterDeliveryAnnotations(layout.DeliveryAnnotations.Slice(payload), out var deliveryAnnotationCount);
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

        var applicationProperties = layout.ApplicationProperties.Slice(payload);
        var applicationPropertyCount = 0;
        if (!applicationProperties.IsEmpty)
        {
            AmqpReader.Validate(applicationProperties);
            applicationPropertyCount = new AmqpMapReader(applicationProperties).Count;
        }

        var error = MessageLimits.CheckIdentifiers(messageIdLength, sessionId, partitionKey);
        error = error.IsSuccess ? MessageLimits.CheckDeliveryAnnotations(deliveryAnnotationCount) : error;
        error = error.IsSuccess ? MessageLimits.CheckAnnotations(annotationCount) : error;
        error = error.IsSuccess ? MessageLimits.CheckApplicationProperties(applicationPropertyCount) : error;
        if (!error.IsSuccess)
        {
            return error;
        }

        applicationProperties = PropertyMerger.Merge(applicationProperties, applicationPropertyCount);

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
            Copy(payload, layout, deliveryAnnotations, annotations, propertiesSection, applicationProperties),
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
    /// Returns the delivery annotations without those of the broker, in the same way as <see cref="FilterAnnotations"/>.
    /// </summary>
    /// <remarks>
    /// An application can send a message again that it received. An old lock token must not reach the next receiver.
    /// </remarks>
    private static ReadOnlySpan<byte> FilterDeliveryAnnotations(ReadOnlySpan<byte> section, out int kept)
    {
        kept = 0;
        if (section.IsEmpty)
        {
            return section;
        }

        AmqpReader.Validate(section);

        var annotations = new AmqpMapReader(section);
        while (annotations.MoveNext())
        {
            if (!MessageAnnotationNames.IsBrokerOwnedForDelivery(annotations.Key))
            {
                kept++;
            }
        }

        if (kept == annotations.Count)
        {
            return section;
        }

        return kept == 0 ? default : RemoveBrokerOwned(section, AmqpDescriptor.DeliveryAnnotations, kept);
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

        return kept == 0 ? default : RemoveBrokerOwned(section, AmqpDescriptor.MessageAnnotations, kept);
    }

    private static ReadOnlySpan<byte> RemoveBrokerOwned(ReadOnlySpan<byte> section, ulong descriptor, int kept)
    {
        // Only a message that was received before and is sent again gets here. The result is always shorter.
        var buffer = new byte[section.Length];
        var writer = new AmqpWriter(buffer);
        writer.WriteDescriptor(descriptor);
        var map = writer.BeginMap();
        var annotations = new AmqpMapReader(section);
        while (annotations.MoveNext())
        {
            var isBrokerOwned = descriptor == AmqpDescriptor.DeliveryAnnotations
                ? MessageAnnotationNames.IsBrokerOwnedForDelivery(annotations.Key)
                : MessageAnnotationNames.IsBrokerOwned(annotations.Key);
            if (!isBrokerOwned)
            {
                writer.WriteEncoded(annotations.Key);
                writer.WriteEncoded(annotations.Value);
            }
        }

        writer.EndMap(map, kept);
        return buffer.AsSpan(0, (int)writer.BytesWritten);
    }

    private static EncodedMessage Copy(
        ReadOnlySpan<byte> payload,
        in AmqpMessageLayout layout,
        ReadOnlySpan<byte> deliveryAnnotations,
        ReadOnlySpan<byte> annotations,
        scoped ReadOnlySpan<byte> properties,
        ReadOnlySpan<byte> applicationProperties)
    {
        var bytes = ContentAllocator.Allocate(
            layout.Header.Length + deliveryAnnotations.Length + annotations.Length + properties.Length
            + applicationProperties.Length + layout.Body.Length + layout.Footer.Length);
        var position = 0;
        var headerRange = Append(layout.Header.Slice(payload), bytes, ref position);
        Append(deliveryAnnotations, bytes, ref position);
        var sections = new MessageSections(
            Header: headerRange,
            MessageAnnotations: Append(annotations, bytes, ref position),
            Properties: Append(properties, bytes, ref position),
            ApplicationProperties: Append(applicationProperties, bytes, ref position),
            Body: Append(layout.Body.Slice(payload), bytes, ref position),
            Footer: Append(layout.Footer.Slice(payload), bytes, ref position));
        if (!layout.Footer.IsEmpty)
        {
            ConvertFooterKeys(bytes.AsSpan(sections.Footer.Offset, sections.Footer.Length));
        }

        return new EncodedMessage(bytes, sections);
    }

    /// <summary>Turns the keys of a footer that are strings into symbols, which have the same length.</summary>
    /// <remarks>
    /// The Java SDK sends strings but fails when it receives them, and its live tests receive the footer that they sent.
    /// https://github.com/Azure/azure-sdk-for-java/blob/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/servicebus/azure-messaging-servicebus/src/test/java/com/azure/messaging/servicebus/ServiceBusReceiverAsyncClientIntegrationTest.java#L1284
    /// </remarks>
    private static void ConvertFooterKeys(Span<byte> footer)
    {
        try
        {
            // First, so that an invalid footer does not change at all.
            AmqpReader.Validate(footer);

            var pairs = new AmqpMapReader(footer);
            while (pairs.MoveNext())
            {
                var key = new AmqpReader(pairs.Key);
                // A symbol can only have ASCII characters.
                if (key.PeekType() == AmqpType.String && Ascii.IsValid(key.ReadUtf8()) && footer.Overlaps(pairs.Key, out var offset))
                {
                    footer[offset] = footer[offset] == FormatCode.String8 ? FormatCode.Symbol8 : FormatCode.Symbol32;
                }
            }
        }
        catch (AmqpDecodeException)
        {
            // The broker does not read the footer, so the receiver gets it as it was sent.
        }
    }

    private static SectionRange Append(ReadOnlySpan<byte> section, Span<byte> destination, ref int position)
    {
        section.CopyTo(destination[position..]);
        var range = new SectionRange(position, section.Length);
        position += section.Length;
        return range;
    }
}
