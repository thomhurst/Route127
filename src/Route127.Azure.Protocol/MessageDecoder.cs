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
    // In milliseconds. Anything longer is out of range when it is added to any DateTimeOffset.
    private const long MaxTimeToLive = 315_537_897_599_999;

    /// <summary>
    /// Copies a message without its delivery annotations and without the annotations that only the broker may set.
    /// </summary>
    /// <remarks>
    /// Checks everything that the broker reads later. The body and footer pass through it unread, so only their type and
    /// size are checked.
    /// </remarks>
    /// <param name="payload">The encoded message. Not used after the call returns.</param>
    /// <param name="item">The message and the values that the broker acts on.</param>
    /// <param name="error">The reason why the message cannot be decoded, or the default value.</param>
    /// <returns>False when the message cannot be decoded.</returns>
    public static bool TryDecode(ReadOnlySpan<byte> payload, out EnqueueItem item, out MessageDecodeError error)
    {
        try
        {
            error = Decode(payload, out item);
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
    private static MessageDecodeError Decode(ReadOnlySpan<byte> payload, out EnqueueItem item)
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

        item = new EnqueueItem(
            Copy(payload, layout, annotations),
            new SendOptions
            {
                MessageId = messageId,
                SessionId = sessionId,
                PartitionKey = partitionKey,
                TimeToLive = GetTimeToLive(headerTimeToLive, creationTime, absoluteExpiryTime),
                ScheduledEnqueueTime = scheduledTime,
            });
        return default;
    }

    /// <summary>Returns the time-to-live that the sender asked for, or null when it set none or the message never expires.</summary>
    /// <remarks>
    /// The header field ends at about 49.7 days. For a longer time, the SDKs send its maximum and the exact times in the
    /// properties:
    /// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/core/Azure.Core.Amqp/src/Shared/AmqpAnnotatedMessageConverter.cs#L247-L268
    /// </remarks>
    private static TimeSpan? GetTimeToLive(uint? header, long? creationTime, long? absoluteExpiryTime)
    {
        if (header is not { } milliseconds)
        {
            return null;
        }

        if (milliseconds == uint.MaxValue && creationTime is { } created && absoluteExpiryTime is { } expires)
        {
            // The sender chooses both values, so the difference can be outside the range of a long.
            var difference = (Int128)expires - created;
            if (difference > milliseconds)
            {
                // The SDKs cut an expiry time that is out of range to the maximum, so that one means "never".
                return difference > MaxTimeToLive || AmqpTimestamp.ToDateTime(expires) == DateTime.MaxValue
                    ? null
                    : TimeSpan.FromTicks((long)difference * TimeSpan.TicksPerMillisecond);
            }
        }

        return TimeSpan.FromTicks(milliseconds * TimeSpan.TicksPerMillisecond);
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
