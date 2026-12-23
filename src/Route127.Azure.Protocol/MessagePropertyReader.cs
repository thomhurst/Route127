using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>Creates readers for messages that <see cref="MessageDecoder"/> or <see cref="MessageRewriter"/> made.</summary>
public sealed class MessagePropertyReaderFactory : IMessagePropertyReaderFactory
{
    /// <inheritdoc/>
    public IMessagePropertyReader Create(EncodedMessage message) => new MessagePropertyReader(message);
}

/// <summary>Reads properties from the encoded bytes each time that one is asked for.</summary>
internal sealed class MessagePropertyReader : IMessagePropertyReader
{
    private readonly EncodedMessage _message;

    public MessagePropertyReader(EncodedMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        _message = message;
    }

    /// <inheritdoc/>
    public bool TryGetSystem(string name, out PropertyValue value)
    {
        ArgumentNullException.ThrowIfNull(name);

        if (Is(name, "TimeToLive"))
        {
            return TryGetTimeToLive(out value);
        }

        if (Is(name, "PartitionKey"))
        {
            return TryGetAnnotation(MessageAnnotationNames.PartitionKey, out value);
        }

        if (Is(name, "ViaPartitionKey"))
        {
            return TryGetAnnotation(MessageAnnotationNames.ViaPartitionKey, out value);
        }

        if (Is(name, "ScheduledEnqueueTimeUtc"))
        {
            return TryGetAnnotation(MessageAnnotationNames.ScheduledEnqueueTime, out value);
        }

        var text = GetPropertiesField(name);
        value = text is null ? default : PropertyValue.FromString(text);
        return text is not null;
    }

    /// <inheritdoc/>
    /// <remarks>When names differ only in case, the one with the same case as <paramref name="name"/> is found first.</remarks>
    public bool TryGetUser(string name, out PropertyValue value)
    {
        ArgumentNullException.ThrowIfNull(name);

        ReadOnlySpan<byte> found = default;
        var properties = new AmqpMapReader(_message.GetSection(_message.Sections.ApplicationProperties));
        while (properties.MoveNext())
        {
            if (!PropertyName.Matches(properties.Key, name, out var isExact))
            {
                continue;
            }

            if (isExact)
            {
                found = properties.Value;
                break;
            }

            if (found.IsEmpty)
            {
                found = properties.Value;
            }
        }

        // An encoded value has at least one byte, also when it is null.
        value = found.IsEmpty ? default : PropertyValueCodec.Read(found);
        return !found.IsEmpty;
    }

    private static bool Is(string name, string expected) => name.Equals(expected, StringComparison.OrdinalIgnoreCase);

    private bool TryGetTimeToLive(out PropertyValue value)
    {
        value = default;
        var header = _message.GetSection(_message.Sections.Header);
        var milliseconds = header.IsEmpty ? null : AmqpMessageHeader.Decode(header).TimeToLive;

        // Only the maximum can stand for a longer time, so the properties are not read for any other value.
        long? creationTime = null;
        long? absoluteExpiryTime = null;
        if (milliseconds == uint.MaxValue && _message.GetSection(_message.Sections.Properties) is { IsEmpty: false } section)
        {
            var properties = AmqpMessageProperties.Decode(section);
            creationTime = properties.CreationTime;
            absoluteExpiryTime = properties.AbsoluteExpiryTime;
        }

        if (MessageTimeToLive.Get(milliseconds, creationTime, absoluteExpiryTime) is not { } timeToLive)
        {
            return false;
        }

        value = PropertyValue.FromTimeSpan(timeToLive);
        return true;
    }

    private bool TryGetAnnotation(ReadOnlySpan<byte> key, out PropertyValue value)
    {
        value = AmqpMapReader.TryFind(_message.GetSection(_message.Sections.MessageAnnotations), key, out var encoded)
            ? PropertyValueCodec.Read(encoded)
            : default;
        return value.Kind != PropertyValueKind.Null;
    }

    private string? GetPropertiesField(string name)
    {
        var section = _message.GetSection(_message.Sections.Properties);
        if (section.IsEmpty)
        {
            return null;
        }

        var properties = AmqpMessageProperties.Decode(section);
        return name switch
        {
            _ when Is(name, "MessageId") => MessageIdText.Read(properties.MessageId),
            _ when Is(name, "CorrelationId") => MessageIdText.Read(properties.CorrelationId),
            _ when Is(name, "To") => PropertyValueCodec.ToText(properties.To),
            _ when Is(name, "ReplyTo") => PropertyValueCodec.ToText(properties.ReplyTo),
            _ when Is(name, "ContentType") => PropertyValueCodec.ToText(properties.ContentType),
            _ when Is(name, "Label") || Is(name, "Subject") => PropertyValueCodec.ToText(properties.Subject),
            _ when Is(name, "SessionId") => PropertyValueCodec.ToText(properties.GroupId),
            _ when Is(name, "ReplyToSessionId") => PropertyValueCodec.ToText(properties.ReplyToGroupId),
            _ => null,
        };
    }
}
