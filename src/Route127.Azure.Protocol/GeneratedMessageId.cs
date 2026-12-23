using Route127.Amqp;

namespace Route127.Azure.Protocol;

/// <summary>Writes a new message id into the properties of a message that has none.</summary>
/// <remarks>
/// The JavaScript SDK cannot settle a message without an id:
/// https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/src/core/autoLockRenewer.ts
/// The id is a string, which every SDK can read. Its format is our own choice, see docs/compatibility.md.
/// </remarks>
internal static class GeneratedMessageId
{
    // 16 random bytes in hexadecimal, which looks like a GUID in format N.
    private const int TextLength = 32;

    // A descriptor, a list with sizes of four bytes, and the id with its prefix of two bytes.
    private const int MaxAddedLength = 3 + 9 + 2 + TextLength;

    /// <summary>Returns a size that is enough for the new section.</summary>
    /// <param name="section">The properties section of the message, or empty.</param>
    public static int GetMaxLength(ReadOnlySpan<byte> section) => section.Length + MaxAddedLength;

    /// <summary>Writes a properties section with a new id and the other fields of the message.</summary>
    /// <param name="section">The valid properties section of the message, without an id, or empty.</param>
    /// <param name="destination">Receives the section. <see cref="GetMaxLength"/> gives a sufficient size.</param>
    /// <returns>The number of bytes that were written.</returns>
    public static int AddTo(ReadOnlySpan<byte> section, Span<byte> destination)
    {
        var count = 1;
        ReadOnlySpan<byte> otherFields = default;
        if (!section.IsEmpty)
        {
            var reader = new AmqpReader(section);
            reader.ReadDescriptor();
            var fields = reader.ReadList(out var existing);
            if (existing > 0)
            {
                // The id is the first field, and it is null.
                fields.Skip();
                otherFields = fields.Remaining;
                count = existing;
            }
        }

        // An id must be unique but is not a secret, so it does not need the slower generator of Guid.NewGuid.
        Span<byte> value = stackalloc byte[TextLength / 2];
        Random.Shared.NextBytes(value);
        Span<byte> id = stackalloc byte[TextLength];
        Convert.TryToHexStringLower(value, id, out _);

        var writer = new AmqpWriter(destination);
        writer.WriteDescriptor(AmqpDescriptor.Properties);
        var list = writer.BeginList();
        writer.WriteString(id);
        writer.WriteEncoded(otherFields);
        writer.EndList(list, count);
        return (int)writer.BytesWritten;
    }
}
