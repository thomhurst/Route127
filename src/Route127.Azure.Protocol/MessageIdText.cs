using System.Globalization;
using Route127.Amqp;

namespace Route127.Azure.Protocol;

/// <summary>Gives the text form of a message id or correlation id, which can have several types.</summary>
/// <remarks>
/// The text is the one that the .NET SDK shows:
/// https://github.com/Azure/azure-amqp/blob/a09e9eb5b166245a9fe11e64cb5f3f0d8657d835/src/Framing/MessageId.cs
/// </remarks>
internal static class MessageIdText
{
    /// <summary>Returns the text, or null when the field is absent.</summary>
    /// <param name="encoded">The encoded id, or empty.</param>
    /// <exception cref="AmqpDecodeException">The type is not allowed for an id.</exception>
    public static string? Read(ReadOnlySpan<byte> encoded) => Read(encoded, out _);

    /// <summary>Returns the text, or null when the field is absent.</summary>
    /// <param name="encoded">The encoded id, or empty.</param>
    /// <param name="length">The number of characters, or of bytes when the id is binary. Its text has two for each byte.</param>
    /// <exception cref="AmqpDecodeException">The type is not allowed for an id.</exception>
    public static string? Read(ReadOnlySpan<byte> encoded, out int length)
    {
        length = 0;
        if (encoded.IsEmpty)
        {
            return null;
        }

        var reader = new AmqpReader(encoded);
        var type = reader.PeekType();
        CheckType(type);
        var text = type switch
        {
            AmqpType.String or AmqpType.Symbol => reader.ReadString(),
            AmqpType.Uuid => reader.ReadGuid().ToString("D", CultureInfo.InvariantCulture),
            AmqpType.Binary => Convert.ToHexString(reader.ReadBinary()),
            _ => reader.ReadUInt64().ToString(CultureInfo.InvariantCulture),
        };
        length = type == AmqpType.Binary ? text.Length / 2 : text.Length;
        return text;
    }

    /// <summary>Checks the type of an id without creating its text.</summary>
    /// <param name="encoded">The encoded id, or empty.</param>
    /// <exception cref="AmqpDecodeException">The type is not allowed for an id.</exception>
    public static void Validate(ReadOnlySpan<byte> encoded)
    {
        if (!encoded.IsEmpty)
        {
            CheckType(new AmqpReader(encoded).PeekType());
        }
    }

    private static void CheckType(AmqpType type)
    {
        // The specification allows ulong only. The narrower unsigned types are read too, as everywhere in the codec.
        if (type is not (AmqpType.String or AmqpType.Symbol or AmqpType.Uuid or AmqpType.Binary
            or AmqpType.ULong or AmqpType.UInt or AmqpType.UShort or AmqpType.UByte))
        {
            throw new AmqpDecodeException("A message id or correlation id has the wrong type.");
        }
    }
}
