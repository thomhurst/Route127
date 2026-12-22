using System.Buffers;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>Changes the application properties of messages. All other sections are copied byte for byte.</summary>
/// <remarks>
/// The message must come from <see cref="MessageDecoder"/> or from this class, and a value of kind
/// <see cref="PropertyValueKind.Encoded"/> must be one valid encoded value.
/// </remarks>
public sealed class MessageRewriter : IMessageRewriter
{
    /// <inheritdoc/>
    /// <remarks>
    /// Names are compared without regard to case, and a property that exists keeps its spelling. When several names differ
    /// only in case, setting changes the one with the same case or else the first, and removing removes them all.
    /// </remarks>
    /// <exception cref="NotSupportedException">A change is for a system property.</exception>
    public EncodedMessage Apply(EncodedMessage message, IReadOnlyList<PropertyChange> changes)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(changes);

        var section = message.GetSection(message.Sections.ApplicationProperties);
        var properties = ReadProperties(section);
        foreach (var change in changes)
        {
            if (change.IsSystem)
            {
                throw new NotSupportedException("Changing a system property is not supported.");
            }

            Apply(change, section, properties);
        }

        return changes.Count == 0 ? message : ReplaceSection(message, Encode(section, properties));
    }

    private static List<Property> ReadProperties(ReadOnlySpan<byte> section)
    {
        var properties = new List<Property>();
        if (section.IsEmpty)
        {
            return properties;
        }

        var reader = new AmqpReader(section);
        reader.ReadDescriptor();
        var pairs = reader.ReadMap(out _);
        var start = section.Length - pairs.Remaining.Length;
        while (!pairs.AtEnd)
        {
            var key = start + pairs.Consumed;
            pairs.Skip();
            var value = start + pairs.Consumed;
            pairs.Skip();
            properties.Add(new Property { Key = key..value, Value = value..(start + pairs.Consumed) });
        }

        return properties;
    }

    private static void Apply(in PropertyChange change, ReadOnlySpan<byte> section, List<Property> properties)
    {
        var found = -1;
        for (var i = 0; i < properties.Count; i++)
        {
            if (!Matches(properties[i], section, change.Name, out var isExact))
            {
                continue;
            }

            if (change.IsRemoval)
            {
                properties.RemoveAt(i--);
                continue;
            }

            if (isExact)
            {
                found = i;
                break;
            }

            if (found < 0)
            {
                found = i;
            }
        }

        if (change.IsRemoval)
        {
            return;
        }

        if (found < 0)
        {
            properties.Add(new Property { NewName = change.Name, NewValue = change.Value });
        }
        else
        {
            properties[found] = properties[found] with { NewValue = change.Value };
        }
    }

    private static bool Matches(in Property property, ReadOnlySpan<byte> section, string name, out bool isExact) =>
        property.NewName is { } newName
            ? PropertyName.Matches(newName, name, out isExact)
            : PropertyName.Matches(section[property.Key], name, out isExact);

    /// <summary>Returns the new section, or empty when there are no properties.</summary>
    private static ReadOnlySpan<byte> Encode(ReadOnlySpan<byte> section, List<Property> properties)
    {
        if (properties.Count == 0)
        {
            return default;
        }

        var output = new ArrayBufferWriter<byte>(section.Length + 256);
        var writer = new AmqpWriter(output);
        try
        {
            writer.WriteDescriptor(AmqpDescriptor.ApplicationProperties);
            var map = writer.BeginMap();
            foreach (var property in properties)
            {
                if (property.NewName is { } name)
                {
                    writer.WriteString(name);
                }
                else
                {
                    writer.WriteEncoded(section[property.Key]);
                }

                if (property.NewValue is { } value)
                {
                    PropertyValueCodec.Write(ref writer, value);
                }
                else
                {
                    writer.WriteEncoded(section[property.Value]);
                }
            }

            writer.EndMap(map, properties.Count);
            writer.Flush();
            return output.WrittenSpan;
        }
        finally
        {
            writer.Dispose();
        }
    }

    private static EncodedMessage ReplaceSection(EncodedMessage message, ReadOnlySpan<byte> applicationProperties)
    {
        var source = message.Bytes.Span;
        var sections = message.Sections;

        // The sections have no gaps, so this is also the right place when the message has no application properties yet.
        var start = sections.Header.Length + sections.MessageAnnotations.Length + sections.Properties.Length;
        var end = start + sections.ApplicationProperties.Length;
        var difference = applicationProperties.Length - sections.ApplicationProperties.Length;

        var bytes = GC.AllocateUninitializedArray<byte>(source.Length + difference);
        source[..start].CopyTo(bytes);
        applicationProperties.CopyTo(bytes.AsSpan(start));
        source[end..].CopyTo(bytes.AsSpan(start + applicationProperties.Length));

        return new EncodedMessage(
            bytes,
            sections with
            {
                ApplicationProperties = new SectionRange(start, applicationProperties.Length),
                Body = sections.Body with { Offset = sections.Body.Offset + difference },
                Footer = sections.Footer with { Offset = sections.Footer.Offset + difference },
            });
    }

    /// <summary>One property. Ranges are positions in the section that the message had before.</summary>
    private readonly record struct Property
    {
        public Range Key { get; init; }

        public Range Value { get; init; }

        /// <summary>The name of a property that the message did not have, or null.</summary>
        public string? NewName { get; init; }

        /// <summary>The value that replaces the one at <see cref="Value"/>, or null.</summary>
        public PropertyValue? NewValue { get; init; }
    }
}
