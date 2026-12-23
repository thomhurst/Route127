using System.Runtime.CompilerServices;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>Collects changes of system properties, and writes them to the sections where <see cref="MessagePropertyReader"/> reads them.</summary>
/// <remarks>
/// Null clears a field and removes an annotation. A mutable value on the stack, because each changed message needs one: always pass
/// it by reference.
/// </remarks>
internal struct SystemChanges
{
    // The positions of the fields in their lists (AMQP 1.0, part 3, sections 3.2.1 and 3.2.4).
    private const int TimeToLiveField = 2;
    private const int MessageIdField = 0;
    private const int ToField = 2;
    private const int SubjectField = 3;
    private const int ReplyToField = 4;
    private const int CorrelationIdField = 5;
    private const int ContentTypeField = 6;
    private const int AbsoluteExpiryTimeField = 8;
    private const int GroupIdField = 10;
    private const int ReplyToGroupIdField = 12;

    // The new values by the position of the field. Null means that there is no change.
    private HeaderFields _header;
    private PropertiesFields _properties;
    private PropertyValue? _partitionKey;
    private PropertyValue? _scheduledEnqueueTime;

    /// <summary>Adds a change. A later change of the same property replaces an earlier one.</summary>
    /// <exception cref="ArgumentException">The property cannot be set, or the value does not have its type.</exception>
    public void Add(in PropertyChange change)
    {
        var name = change.Name;
        var value = change.IsRemoval ? default : change.Value;
        if (Is(name, "TimeToLive"))
        {
            Check(name, value, PropertyValueKind.TimeSpan);
            if (value.Kind != PropertyValueKind.Null
                && value.Bits is < TimeSpan.TicksPerMillisecond or > uint.MaxValue * TimeSpan.TicksPerMillisecond)
            {
                throw new ArgumentException("The time to live is out of range.", nameof(change));
            }

            _header[TimeToLiveField] = value;

            // The sender worked this time out from the old time-to-live. It would replace a new one that is the maximum of the
            // header field, and the .NET SDK reads the time-to-live from it for any value.
            _properties[AbsoluteExpiryTimeField] = default(PropertyValue);
        }
        else if (Is(name, "ScheduledEnqueueTimeUtc"))
        {
            Check(name, value, PropertyValueKind.DateTime);
            _scheduledEnqueueTime = value;
        }
        else if (Is(name, "PartitionKey"))
        {
            Check(name, value, PropertyValueKind.String);
            _partitionKey = value;
        }
        else if (Is(name, "MessageId") && value.Kind == PropertyValueKind.Encoded)
        {
            CheckEncodedId(value);
            _properties[MessageIdField] = value;
        }
        else
        {
            Check(name, value, PropertyValueKind.String);
            _properties[GetPropertiesField(name)] = value;
        }
    }

    /// <summary>Writes the header with the changes.</summary>
    /// <returns>Where the new header is in the output, or null when the old one stays.</returns>
    public readonly SectionRange? WriteHeader(ref AmqpWriter writer, ReadOnlySpan<byte> section) =>
        WriteList(ref writer, section, AmqpDescriptor.Header, _header);

    /// <summary>Writes the properties with the changes.</summary>
    /// <returns>Where the new properties are in the output, or null when the old ones stay.</returns>
    public readonly SectionRange? WriteProperties(ref AmqpWriter writer, ReadOnlySpan<byte> section) =>
        WriteList(ref writer, section, AmqpDescriptor.Properties, _properties);

    /// <summary>Writes the message annotations with the changes, or nothing when none are left.</summary>
    /// <returns>Where the new annotations are in the output, or null when the old ones stay.</returns>
    public readonly SectionRange? WriteAnnotations(ref AmqpWriter writer, ReadOnlySpan<byte> section)
    {
        if (_partitionKey is null && _scheduledEnqueueTime is null)
        {
            return null;
        }

        // The count comes first, because an empty map must not be written.
        var count = CountValue(_partitionKey) + CountValue(_scheduledEnqueueTime);
        var annotations = new AmqpMapReader(section);
        while (annotations.MoveNext())
        {
            count += IsReplaced(annotations) ? 0 : 1;
        }

        var start = (int)writer.BytesWritten;
        if (count == 0)
        {
            return new SectionRange(start, 0);
        }

        writer.WriteDescriptor(AmqpDescriptor.MessageAnnotations);
        var map = writer.BeginMap();
        annotations = new AmqpMapReader(section);
        while (annotations.MoveNext())
        {
            if (!IsReplaced(annotations))
            {
                writer.WriteEncoded(annotations.Key);
                writer.WriteEncoded(annotations.Value);
            }
        }

        WriteAnnotation(ref writer, MessageAnnotationNames.PartitionKey, _partitionKey);
        WriteAnnotation(ref writer, MessageAnnotationNames.ScheduledEnqueueTime, _scheduledEnqueueTime);
        writer.EndMap(map, count);

        return new SectionRange(start, (int)writer.BytesWritten - start);
    }

    private readonly bool IsReplaced(in AmqpMapReader annotation) =>
        (_partitionKey is not null && annotation.KeyEquals(MessageAnnotationNames.PartitionKey))
        || (_scheduledEnqueueTime is not null && annotation.KeyEquals(MessageAnnotationNames.ScheduledEnqueueTime));

    private static int CountValue(PropertyValue? value) => value is { Kind: not PropertyValueKind.Null } ? 1 : 0;

    private static void WriteAnnotation(ref AmqpWriter writer, ReadOnlySpan<byte> key, PropertyValue? value)
    {
        if (value is { Kind: not PropertyValueKind.Null } present)
        {
            writer.WriteSymbol(key);
            PropertyValueCodec.Write(ref writer, present);
        }
    }

    /// <summary>Replaces fields of a composite type, and copies the others in their encoded form.</summary>
    private static SectionRange? WriteList(
        ref AmqpWriter writer, ReadOnlySpan<byte> section, ulong descriptor, scoped ReadOnlySpan<PropertyValue?> changes)
    {
        // The list needs a field only up to the last one that gets a value. Clearing a field that is not there changes nothing.
        var last = -1;
        var hasChanges = false;
        for (var i = 0; i < changes.Length; i++)
        {
            if (changes[i] is { } change)
            {
                hasChanges = true;
                last = change.Kind == PropertyValueKind.Null ? last : i;
            }
        }

        if (last < 0 && (section.IsEmpty || !hasChanges))
        {
            return null;
        }

        AmqpReader fields = default;
        var existing = 0;
        if (!section.IsEmpty)
        {
            var reader = new AmqpReader(section);
            reader.ReadDescriptor();
            fields = reader.ReadList(out existing);
        }

        var start = (int)writer.BytesWritten;
        var count = Math.Max(existing, last + 1);
        writer.WriteDescriptor(descriptor);
        var list = writer.BeginList();
        for (var i = 0; i < count; i++)
        {
            var old = i < existing ? fields.ReadEncodedValue() : default;
            if (i < changes.Length && changes[i] is { } value)
            {
                WriteField(ref writer, descriptor, i, value);
            }
            else if (old.IsEmpty)
            {
                writer.WriteNull();
            }
            else
            {
                writer.WriteEncoded(old);
            }
        }

        writer.EndList(list, count);

        return new SectionRange(start, (int)writer.BytesWritten - start);
    }

    private static void WriteField(ref AmqpWriter writer, ulong descriptor, int field, PropertyValue value)
    {
        if (value.Kind == PropertyValueKind.TimeSpan)
        {
            writer.WriteUInt32((uint)(value.Bits / TimeSpan.TicksPerMillisecond));
        }
        else if (descriptor == AmqpDescriptor.Properties && field == ContentTypeField && value.Kind == PropertyValueKind.String)
        {
            writer.WriteSymbol((string)value.Reference!);
        }
        else
        {
            PropertyValueCodec.Write(ref writer, value);
        }
    }

    private static int GetPropertiesField(string name) => name switch
    {
        _ when Is(name, "MessageId") => MessageIdField,
        _ when Is(name, "CorrelationId") => CorrelationIdField,
        _ when Is(name, "To") => ToField,
        _ when Is(name, "ReplyTo") => ReplyToField,
        _ when Is(name, "ContentType") => ContentTypeField,
        _ when Is(name, "Label") || Is(name, "Subject") => SubjectField,
        _ when Is(name, "SessionId") => GroupIdField,
        _ when Is(name, "ReplyToSessionId") => ReplyToGroupIdField,
        _ => throw new ArgumentException($"The system property '{name}' cannot be changed.", nameof(name)),
    };

    private static bool Is(string name, string expected) => name.Equals(expected, StringComparison.OrdinalIgnoreCase);

    /// <summary>Checks an id that is not a string. Its encoded form keeps the type that the client chose.</summary>
    private static void CheckEncodedId(PropertyValue value)
    {
        try
        {
            MessageIdText.Validate((byte[])value.Reference!);
        }
        catch (AmqpDecodeException exception)
        {
            throw new ArgumentException("The value of the system property 'MessageId' has the wrong type.", nameof(value), exception);
        }
    }

    private static void Check(string name, PropertyValue value, PropertyValueKind expected)
    {
        if (value.Kind != PropertyValueKind.Null && value.Kind != expected)
        {
            throw new ArgumentException($"The value of the system property '{name}' has the wrong type.", nameof(value));
        }
    }

    [InlineArray(TimeToLiveField + 1)]
    private struct HeaderFields
    {
        private PropertyValue? _first;
    }

    [InlineArray(ReplyToGroupIdField + 1)]
    private struct PropertiesFields
    {
        private PropertyValue? _first;
    }
}
