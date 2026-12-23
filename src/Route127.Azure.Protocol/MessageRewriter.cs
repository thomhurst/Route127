using System.Buffers;
using System.Runtime.CompilerServices;
using Route127.Amqp;
using Route127.Azure.Broker;
using Route127.Buffers;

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

    /// <summary>The room for changes in the first buffer. A larger change makes the buffer grow.</summary>
    private const int SpareCapacity = 256;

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

        if (changes.Count == 0)
        {
            return new BrokerResult<EncodedMessage>(default, message);
        }

        // Enumerating the interface would allocate.
        var userChanges = 0;
        for (var i = 0; i < changes.Count; i++)
        {
            userChanges += changes[i].IsSystem ? 0 : 1;
        }

        var sections = message.Sections;
        SectionRange? header = null;
        SectionRange? annotations = null;
        SectionRange? properties = null;
        SectionRange? applicationProperties = null;

        // The changed sections are collected first, because the size of the new message depends on them.
        using var output = new PooledBuffer(
            sections.Header.Length + sections.MessageAnnotations.Length + sections.Properties.Length + sections.ApplicationProperties.Length
            + SpareCapacity);
        var writer = new AmqpWriter(output);
        try
        {
            if (userChanges < changes.Count)
            {
                WriteSystemSections(ref writer, message, changes, out header, out annotations, out properties);
            }

            // The decoder leaves room for one action and for dead-lettering. A client that changes properties, or the actions of
            // several topics in a chain, can still add too many. Nobody could read such a message again.
            if (userChanges > 0
                && !TryWriteApplicationProperties(
                    ref writer, message.GetSection(sections.ApplicationProperties), changes, userChanges, out applicationProperties))
            {
                return new BrokerResult<EncodedMessage>(
                    new BrokerError(BrokerErrorCode.InvalidArgument, "The message would have too many application properties."), null);
            }

            writer.Flush();
        }
        finally
        {
            writer.Dispose();
        }

        var changed = output.WrittenSpan;
        return new BrokerResult<EncodedMessage>(default, Join(
            message,
            GetSection(message, sections.Header, changed, header),
            GetSection(message, sections.MessageAnnotations, changed, annotations),
            GetSection(message, sections.Properties, changed, properties),
            GetSection(message, sections.ApplicationProperties, changed, applicationProperties)));
    }

    /// <summary>Writes the sections with system properties that change.</summary>
    /// <remarks>Never inlined, so that a message without such changes does not pay for clearing <see cref="SystemChanges"/>.</remarks>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void WriteSystemSections(
        ref AmqpWriter writer, EncodedMessage message, IReadOnlyList<PropertyChange> changes, out SectionRange? header,
        out SectionRange? annotations, out SectionRange? properties)
    {
        var system = new SystemChanges();
        for (var i = 0; i < changes.Count; i++)
        {
            if (changes[i].IsSystem)
            {
                system.Add(changes[i]);
            }
        }

        var sections = message.Sections;
        header = system.WriteHeader(ref writer, message.GetSection(sections.Header));
        annotations = system.WriteAnnotations(ref writer, message.GetSection(sections.MessageAnnotations));
        properties = system.WriteProperties(ref writer, message.GetSection(sections.Properties));
    }

    /// <summary>Returns the new form of a section, or the one of the message when it did not change.</summary>
    private static ReadOnlySpan<byte> GetSection(
        EncodedMessage message, SectionRange original, ReadOnlySpan<byte> changed, SectionRange? range) =>
        range is { } present ? changed.Slice(present.Offset, present.Length) : message.GetSection(original);

    /// <summary>Writes the application properties with the changes. Writes nothing when none are left.</summary>
    /// <returns>False when there would be too many.</returns>
    private static bool TryWriteApplicationProperties(
        ref AmqpWriter writer, ReadOnlySpan<byte> section, IReadOnlyList<PropertyChange> changes, int userChanges, out SectionRange? range)
    {
        // Each change adds at most one property, so the array never has to grow.
        var existing = new AmqpMapReader(section).Count;
        var rented = ArrayPool<Property>.Shared.Rent(existing + userChanges);
        try
        {
            var count = ReadProperties(section, rented);
            for (var i = 0; i < changes.Count; i++)
            {
                if (!changes[i].IsSystem)
                {
                    Apply(changes, i, section, rented, ref count);
                }
            }

            range = null;
            if (count > MessageLimits.MaxPairs)
            {
                return false;
            }

            var start = (int)writer.BytesWritten;
            if (count > 0)
            {
                Write(ref writer, section, changes, rented.AsSpan(0, count));
            }

            range = new SectionRange(start, (int)writer.BytesWritten - start);
            return true;
        }
        finally
        {
            ArrayPool<Property>.Shared.Return(rented);
        }
    }

    private static int ReadProperties(ReadOnlySpan<byte> section, Span<Property> properties)
    {
        if (section.IsEmpty)
        {
            return 0;
        }

        var reader = new AmqpReader(section);
        reader.ReadDescriptor();
        var pairs = reader.ReadMap(out _);
        var start = section.Length - pairs.Remaining.Length;
        var count = 0;
        while (!pairs.AtEnd)
        {
            var key = start + pairs.Consumed;
            pairs.Skip();
            var value = start + pairs.Consumed;
            pairs.Skip();
            properties[count++] = new Property(key, value, start + pairs.Consumed);
        }

        return count;
    }

    private static void Apply(
        IReadOnlyList<PropertyChange> changes, int index, ReadOnlySpan<byte> section, Span<Property> properties, ref int count)
    {
        var change = changes[index];
        var found = -1;
        for (var i = 0; i < count; i++)
        {
            if (!Matches(properties[i], section, changes, change.Name, out var isExact))
            {
                continue;
            }

            if (change.IsRemoval)
            {
                properties[(i + 1)..count].CopyTo(properties[i..]);
                count--;
                i--;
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
            properties[count++] = new Property(0, 0, 0, NameChange: index, ValueChange: index);
        }
        else
        {
            properties[found] = properties[found] with { ValueChange = index };
        }
    }

    private static bool Matches(
        in Property property, ReadOnlySpan<byte> section, IReadOnlyList<PropertyChange> changes, string name, out bool isExact) =>
        property.NameChange >= 0
            ? PropertyName.Matches(changes[property.NameChange].Name, name, out isExact)
            : PropertyName.Matches(section[property.Key..property.Value], name, out isExact);

    private static void Write(
        ref AmqpWriter writer, ReadOnlySpan<byte> section, IReadOnlyList<PropertyChange> changes, ReadOnlySpan<Property> properties)
    {
        writer.WriteDescriptor(AmqpDescriptor.ApplicationProperties);
        var map = writer.BeginMap();
        foreach (ref readonly var property in properties)
        {
            if (property.NameChange >= 0)
            {
                writer.WriteString(changes[property.NameChange].Name);
            }
            else
            {
                writer.WriteEncoded(section[property.Key..property.Value]);
            }

            if (property.ValueChange >= 0)
            {
                PropertyValueCodec.Write(ref writer, changes[property.ValueChange].Value);
            }
            else
            {
                writer.WriteEncoded(section[property.Value..property.End]);
            }
        }

        writer.EndMap(map, properties.Length);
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
        var bytes = ContentAllocator.Allocate(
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

    /// <summary>One property. Has no references, so that a pooled array keeps nothing alive.</summary>
    /// <param name="Key">The position of the key in the section that the message had before. The value follows it.</param>
    /// <param name="Value">The position of the value.</param>
    /// <param name="End">The position after the value.</param>
    /// <param name="NameChange">The change that added the property and names it, or -1 when the message had it.</param>
    /// <param name="ValueChange">The change with its new value, or -1.</param>
    private readonly record struct Property(int Key, int Value, int End, int NameChange = -1, int ValueChange = -1);
}
