using System.Text;
using Route127.Azure.Broker;

namespace Route127.Testing;

/// <summary>
/// Builds messages from arbitrary bytes. The section ranges are valid, but the bytes are not AMQP, so do not decode them.
/// </summary>
public static class TestMessages
{
    /// <summary>Creates a message with only a body, which holds the text as UTF-8.</summary>
    public static EncodedMessage CreateText(string body = "body") => Create(body: Encoding.UTF8.GetBytes(body));

    /// <summary>Creates a message with the given sections. An empty section is absent.</summary>
    public static EncodedMessage Create(
        ReadOnlySpan<byte> header = default, ReadOnlySpan<byte> messageAnnotations = default, ReadOnlySpan<byte> properties = default,
        ReadOnlySpan<byte> applicationProperties = default, ReadOnlySpan<byte> body = default, ReadOnlySpan<byte> footer = default,
        ReadOnlySpan<byte> deliveryAnnotations = default)
    {
        var bytes = new byte[
            header.Length + deliveryAnnotations.Length + messageAnnotations.Length + properties.Length + applicationProperties.Length
            + body.Length + footer.Length];
        var offset = 0;
        var headerRange = Append(header, bytes, ref offset);
        Append(deliveryAnnotations, bytes, ref offset);
        var sections = new MessageSections(
            headerRange,
            Append(messageAnnotations, bytes, ref offset),
            Append(properties, bytes, ref offset),
            Append(applicationProperties, bytes, ref offset),
            Append(body, bytes, ref offset),
            Append(footer, bytes, ref offset));

        return new EncodedMessage(bytes, sections);
    }

    /// <summary>Returns the bytes of one section of a message.</summary>
    public static ReadOnlyMemory<byte> GetSection(EncodedMessage message, SectionRange range) => message.Bytes.Slice(range.Offset, range.Length);

    private static SectionRange Append(ReadOnlySpan<byte> section, byte[] destination, ref int offset)
    {
        section.CopyTo(destination.AsSpan(offset));
        var range = new SectionRange(offset, section.Length);
        offset += section.Length;

        return range;
    }
}
