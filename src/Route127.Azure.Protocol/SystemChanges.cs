using System.Buffers;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>Collects changes of system properties, and writes them to the sections where <see cref="MessagePropertyReader"/> reads them.</summary>
/// <remarks>A section without changes is returned as it was. Null clears a field and removes an annotation.</remarks>
internal sealed class SystemChanges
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
    private readonly PropertyValue?[] _header = new PropertyValue?[TimeToLiveField + 1];
    private readonly PropertyValue?[] _properties = new PropertyValue?[ReplyToGroupIdField + 1];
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

    /// <summary>Returns the header with the changes.</summary>
    public ReadOnlySpan<byte> RewriteHeader(ReadOnlySpan<byte> section) => RewriteList(section, AmqpDescriptor.Header, _header);

    /// <summary>Returns the properties with the changes.</summary>
    public ReadOnlySpan<byte> RewriteProperties(ReadOnlySpan<byte> section) =>
        RewriteList(section, AmqpDescriptor.Properties, _properties);

    /// <summary>Returns the message annotations with the changes, or empty when none are left.</summary>
    public ReadOnlySpan<byte> RewriteAnnotations(ReadOnlySpan<byte> section)
    {
        if (_partitionKey is null && _scheduledEnqueueTime is null)
        {
            return section;
        }

        var output = new ArrayBufferWriter<byte>(section.Length + 128);
        var writer = new AmqpWriter(output);
        try
        {
            writer.WriteDescriptor(AmqpDescriptor.MessageAnnotations);
            var map = writer.BeginMap();
            var count = 0;
            var annotations = new AmqpMapReader(section);
            while (annotations.MoveNext())
            {
                if ((_partitionKey is not null && annotations.KeyEquals(MessageAnnotationNames.PartitionKey))
                    || (_scheduledEnqueueTime is not null && annotations.KeyEquals(MessageAnnotationNames.ScheduledEnqueueTime)))
                {
                    continue;
                }

                writer.WriteEncoded(annotations.Key);
                writer.WriteEncoded(annotations.Value);
                count++;
            }

            count += WriteAnnotation(ref writer, MessageAnnotationNames.PartitionKey, _partitionKey);
            count += WriteAnnotation(ref writer, MessageAnnotationNames.ScheduledEnqueueTime, _scheduledEnqueueTime);
            writer.EndMap(map, count);
            writer.Flush();

            return count == 0 ? default : output.WrittenSpan;
        }
        finally
        {
            writer.Dispose();
        }
    }

    private static int WriteAnnotation(ref AmqpWriter writer, ReadOnlySpan<byte> key, PropertyValue? value)
    {
        if (value is not { Kind: not PropertyValueKind.Null } present)
        {
            return 0;
        }

        writer.WriteSymbol(key);
        PropertyValueCodec.Write(ref writer, present);

        return 1;
    }

    /// <summary>Replaces fields of a composite type, and copies the others in their encoded form.</summary>
    private static ReadOnlySpan<byte> RewriteList(ReadOnlySpan<byte> section, ulong descriptor, PropertyValue?[] changes)
    {
        // The list needs a field only up to the last one that gets a value. Clearing a field that is not there changes nothing.
        var last = Array.FindLastIndex(changes, change => change is { Kind: not PropertyValueKind.Null });
        if (last < 0 && (section.IsEmpty || !Array.Exists(changes, change => change is not null)))
        {
            return section;
        }

        AmqpReader fields = default;
        var existing = 0;
        if (!section.IsEmpty)
        {
            var reader = new AmqpReader(section);
            reader.ReadDescriptor();
            fields = reader.ReadList(out existing);
        }

        var count = Math.Max(existing, last + 1);
        var output = new ArrayBufferWriter<byte>(section.Length + 128);
        var writer = new AmqpWriter(output);
        try
        {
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
            writer.Flush();

            return output.WrittenSpan;
        }
        finally
        {
            writer.Dispose();
        }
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
}
