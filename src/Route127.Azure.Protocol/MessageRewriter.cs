using System.Buffers;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>
/// Changes the application properties of messages, and the system properties that an action can set. Everything else is copied
/// byte for byte.
/// </summary>
/// <remarks>
/// The message must come from <see cref="MessageDecoder"/> or from this class, and a value of kind
/// <see cref="PropertyValueKind.Encoded"/> must be one valid encoded value.
/// </remarks>
public sealed class MessageRewriter : IMessageRewriter
{
    /// <summary>
    /// The most application properties that a rule with an action adds to a message: one for each statement, and its own name.
    /// </summary>
    public const int MaxAddedApplicationProperties = 33;

    /// <summary>The most application properties that dead-lettering adds: the reason and the description.</summary>
    public const int MaxDeadLetterProperties = 2;

    /// <summary>The most message annotations that the action of a rule adds: the partition key and the scheduled time.</summary>
    public const int MaxAddedAnnotations = 2;

    /// <inheritdoc/>
    /// <remarks>
    /// Names are compared without regard to case, and a property that exists keeps its spelling. When several names differ
    /// only in case, setting changes the one with the same case or else the first, and removing removes them all.
    /// </remarks>
    /// <exception cref="ArgumentException">
    /// A change is for a system property that cannot be set, or its value does not have the type of that property. The filter
    /// library checks both when it runs an action.
    /// </exception>
    public BrokerResult<EncodedMessage> Apply(EncodedMessage message, IReadOnlyList<PropertyChange> changes)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(changes);

        SystemChanges? system = null;
        var hasUserChanges = false;
        foreach (var change in changes)
        {
            if (change.IsSystem)
            {
                (system ??= new SystemChanges()).Add(change);
            }
            else
            {
                hasUserChanges = true;
            }
        }

        if (system is null && !hasUserChanges)
        {
            return new BrokerResult<EncodedMessage>(default, message);
        }

        var sections = message.Sections;
        var header = message.GetSection(sections.Header);
        var annotations = message.GetSection(sections.MessageAnnotations);
        var properties = message.GetSection(sections.Properties);
        var applicationProperties = message.GetSection(sections.ApplicationProperties);
        if (system is not null)
        {
            header = system.RewriteHeader(header);
            annotations = system.RewriteAnnotations(annotations);
            properties = system.RewriteProperties(properties);
        }

        if (hasUserChanges)
        {
            var changed = ChangeApplicationProperties(applicationProperties, changes);

            // The decoder leaves room for one action and for dead-lettering. A client that changes properties, or the actions of
            // several topics in a chain, can still add too many. Nobody could read such a message again.
            if (changed.Count > MessageLimits.MaxPairs)
            {
                return new BrokerResult<EncodedMessage>(
                    new BrokerError(BrokerErrorCode.InvalidArgument, "The message would have too many application properties."), null);
            }

            applicationProperties = Encode(applicationProperties, changed);
        }

        return new BrokerResult<EncodedMessage>(default, Join(message, header, annotations, properties, applicationProperties));
    }

    private static List<Property> ChangeApplicationProperties(ReadOnlySpan<byte> section, IReadOnlyList<PropertyChange> changes)
    {
        var properties = ReadProperties(section);
        foreach (var change in changes)
        {
            if (!change.IsSystem)
            {
                Apply(change, section, properties);
            }
        }

        return properties;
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

    /// <summary>Puts new sections before the body and footer of a message.</summary>
    private static EncodedMessage Join(
        EncodedMessage message,
        ReadOnlySpan<byte> header,
        ReadOnlySpan<byte> annotations,
        ReadOnlySpan<byte> properties,
        ReadOnlySpan<byte> applicationProperties)
    {
        // No change affects the delivery annotations. The sections have no gaps, so the body and footer are the rest of the message.
        var sections = message.Sections;
        var rest = message.Bytes.Span[(sections.Header.Length + sections.DeliveryAnnotations.Length + sections.MessageAnnotations.Length
            + sections.Properties.Length + sections.ApplicationProperties.Length)..];
        var deliveryAnnotations = message.GetSection(sections.DeliveryAnnotations);
        var bytes = GC.AllocateUninitializedArray<byte>(
            header.Length + deliveryAnnotations.Length + annotations.Length + properties.Length + applicationProperties.Length + rest.Length);

        var position = 0;
        var headerRange = Append(header, bytes, ref position);
        Append(deliveryAnnotations, bytes, ref position);
        var result = new MessageSections(
            Header: headerRange,
            MessageAnnotations: Append(annotations, bytes, ref position),
            Properties: Append(properties, bytes, ref position),
            ApplicationProperties: Append(applicationProperties, bytes, ref position),
            Body: new SectionRange(position, sections.Body.Length),
            Footer: new SectionRange(position + sections.Body.Length, sections.Footer.Length));
        rest.CopyTo(bytes.AsSpan(position));

        return new EncodedMessage(bytes, result);
    }

    private static SectionRange Append(ReadOnlySpan<byte> section, Span<byte> destination, ref int position)
    {
        section.CopyTo(destination[position..]);
        var range = new SectionRange(position, section.Length);
        position += section.Length;

        return range;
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
