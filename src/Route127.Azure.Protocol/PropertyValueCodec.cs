using System.Globalization;
using System.Text;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>Converts between encoded AMQP values and <see cref="PropertyValue"/>.</summary>
internal static class PropertyValueCodec
{
    // The length of 34 digits, a sign, and an exponent with its own sign, with room to spare.
    private const int MaxDecimalText = 64;

    // The SDKs use these for types that AMQP does not have. A duration and a time are a long with a number of ticks.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpMessageConverter.cs#L200-L210
    private static ReadOnlySpan<byte> TimeSpanName => "com.microsoft:timespan"u8;

    private static ReadOnlySpan<byte> UriName => "com.microsoft:uri"u8;

    private static ReadOnlySpan<byte> DateTimeOffsetName => "com.microsoft:datetime-offset"u8;

    /// <summary>
    /// Reads a value for the broker. Every integer becomes an <see cref="PropertyValueKind.Int64"/>, and every float and
    /// decimal a <see cref="PropertyValueKind.Double"/>. What has no counterpart is <see cref="PropertyValueKind.Encoded"/>.
    /// </summary>
    /// <param name="encoded">One valid encoded value.</param>
    public static PropertyValue Read(ReadOnlySpan<byte> encoded)
    {
        var reader = new AmqpReader(encoded);
        switch (reader.PeekType())
        {
            case AmqpType.Null:
                return default;
            case AmqpType.Boolean:
                return PropertyValue.FromBoolean(reader.ReadBoolean());
            case AmqpType.UByte or AmqpType.UShort or AmqpType.UInt or AmqpType.Byte or AmqpType.Short or AmqpType.Int or AmqpType.Long:
                return PropertyValue.FromInt64(reader.ReadInt64());
            case AmqpType.ULong:
                var number = reader.ReadUInt64();
                return number <= long.MaxValue ? PropertyValue.FromInt64((long)number) : ToEncoded(encoded);
            case AmqpType.Float or AmqpType.Double:
                return PropertyValue.FromDouble(reader.ReadDouble());
            case AmqpType.Decimal32 or AmqpType.Decimal64 or AmqpType.Decimal128:
                return PropertyValue.FromDouble(ToDouble(reader.ReadDecimal()));
            case AmqpType.Timestamp:
                return PropertyValue.FromDateTime(AmqpTimestamp.ToDateTime(reader.ReadTimestamp()));
            case AmqpType.Uuid:
                return PropertyValue.FromGuid(reader.ReadGuid());
            case AmqpType.Binary:
                return PropertyValue.FromBinary(reader.ReadBinary().ToArray());
            case AmqpType.String or AmqpType.Symbol:
                return PropertyValue.FromString(reader.ReadString());
            case AmqpType.Described:
                return ReadDescribed(encoded);
            default:
                return ToEncoded(encoded);
        }
    }

    /// <summary>
    /// Reads a value like <see cref="Read"/>, but so that <see cref="Write"/> gives back the same type and value. What would
    /// change is <see cref="PropertyValueKind.Encoded"/>, for example a short, a float or a date-time offset.
    /// </summary>
    /// <param name="encoded">One valid encoded value.</param>
    public static PropertyValue ReadExact(ReadOnlySpan<byte> encoded)
    {
        var reader = new AmqpReader(encoded);
        switch (reader.PeekType())
        {
            case AmqpType.Int:
                return PropertyValue.FromInt32(reader.ReadInt32());
            case AmqpType.Null or AmqpType.Boolean or AmqpType.Long or AmqpType.Double or AmqpType.Uuid or AmqpType.Binary or AmqpType.String:
                return Read(encoded);
            case AmqpType.Described:
                var value = ReadDescribed(encoded);
                return value.Kind is PropertyValueKind.TimeSpan or PropertyValueKind.Uri ? value : ToEncoded(encoded);
            default:
                return ToEncoded(encoded);
        }
    }

    /// <summary>Writes a value with the type that the SDKs use for it.</summary>
    public static void Write(ref AmqpWriter writer, PropertyValue value)
    {
        switch (value.Kind)
        {
            case PropertyValueKind.Null:
                writer.WriteNull();
                break;
            case PropertyValueKind.String:
                writer.WriteString(GetText(value));
                break;
            case PropertyValueKind.Boolean:
                writer.WriteBoolean(value.Bits != 0);
                break;
            case PropertyValueKind.Int32:
                writer.WriteInt32((int)value.Bits);
                break;
            case PropertyValueKind.Int64:
                writer.WriteInt64(value.Bits);
                break;
            case PropertyValueKind.Double:
                writer.WriteDouble(BitConverter.Int64BitsToDouble(value.Bits));
                break;
            case PropertyValueKind.DateTime:
                writer.WriteTimestamp(AmqpTimestamp.FromDateTime(new DateTime(value.Bits, DateTimeKind.Utc)));
                break;
            case PropertyValueKind.TimeSpan:
                writer.WriteDescriptor(TimeSpanName);
                writer.WriteInt64(value.Bits);
                break;
            case PropertyValueKind.Guid:
                writer.WriteGuid(Guid.ParseExact(GetText(value), "D"));
                break;
            case PropertyValueKind.Uri:
                writer.WriteDescriptor(UriName);
                writer.WriteString(GetText(value));
                break;
            case PropertyValueKind.Binary:
                writer.WriteBinary(GetBytes(value));
                break;
            case PropertyValueKind.Encoded:
                writer.WriteEncoded(GetBytes(value));
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(value), value.Kind, "The kind of property value is unknown.");
        }
    }

    /// <summary>
    /// Writes a value like <see cref="Write"/>, but keeps a time that has a fraction of a millisecond. A timestamp would cut
    /// it. Over AMQP, only a date-time offset can carry such a time, so it is written as one.
    /// </summary>
    public static void WriteExact(ref AmqpWriter writer, PropertyValue value)
    {
        // The largest time has a fraction too, but its timestamp stands for exactly this value.
        if (value.Kind == PropertyValueKind.DateTime
            && value.Bits % TimeSpan.TicksPerMillisecond != 0
            && value.Bits != DateTime.MaxValue.Ticks)
        {
            writer.WriteDescriptor(DateTimeOffsetName);
            writer.WriteInt64(value.Bits);
        }
        else
        {
            Write(ref writer, value);
        }
    }

    /// <summary>Returns the text of a field, or null when it is absent.</summary>
    public static string? ToText(AmqpOptionalBytes field) => field.HasValue ? Encoding.UTF8.GetString(field.Value) : null;

    private static PropertyValue ReadDescribed(ReadOnlySpan<byte> encoded)
    {
        // A descriptor of another type is reserved, and AmqpReader.ReadDescriptor would refuse it.
        var descriptorReader = new AmqpReader(encoded[1..]);
        if (descriptorReader.PeekType() is not (AmqpType.Symbol or AmqpType.String))
        {
            return ToEncoded(encoded);
        }

        var name = descriptorReader.ReadUtf8();
        var value = new AmqpReader(descriptorReader.Remaining);
        switch (value.PeekType())
        {
            case AmqpType.Long when name.SequenceEqual(TimeSpanName):
                return PropertyValue.FromTimeSpan(TimeSpan.FromTicks(value.ReadInt64()));
            case AmqpType.Long when name.SequenceEqual(DateTimeOffsetName):
                var ticks = value.ReadInt64();
                return ticks >= 0 && ticks <= DateTime.MaxValue.Ticks
                    ? new PropertyValue { Kind = PropertyValueKind.DateTime, Bits = ticks }
                    : ToEncoded(encoded);
            case AmqpType.String when name.SequenceEqual(UriName):
                return new PropertyValue { Kind = PropertyValueKind.Uri, Reference = value.ReadString() };
            default:
                return ToEncoded(encoded);
        }
    }

    private static PropertyValue ToEncoded(ReadOnlySpan<byte> encoded) => PropertyValue.FromEncoded(encoded.ToArray());

    private static string GetText(PropertyValue value) =>
        value.Reference as string ?? throw new ArgumentException("The property value has no text.", nameof(value));

    private static byte[] GetBytes(PropertyValue value) =>
        value.Reference as byte[] ?? throw new ArgumentException("The property value has no bytes.", nameof(value));

    /// <summary>Converts an IEEE 754 decimal with a binary coefficient, which is the form that the SDKs send.</summary>
    /// <remarks>
    /// https://github.com/Azure/azure-amqp/blob/a09e9eb5b166245a9fe11e64cb5f3f0d8657d835/src/Encoding/DecimalEncoding.cs
    /// </remarks>
    private static double ToDouble(ReadOnlySpan<byte> bytes)
    {
        var (exponentLength, bias) = bytes.Length switch
        {
            4 => (8, 101),
            8 => (10, 398),
            _ => (14, 6176),
        };

        UInt128 bits = 0;
        foreach (var value in bytes)
        {
            bits = (bits << 8) | value;
        }

        var signPosition = (bytes.Length * 8) - 1;
        var isNegative = (bits >> signPosition & 1) != 0;
        var coefficientLength = signPosition - exponentLength;
        UInt128 coefficient;
        if ((bits >> (signPosition - 2) & 3) != 3)
        {
            coefficient = bits & ((UInt128.One << coefficientLength) - 1);
        }
        else if ((bits >> (signPosition - 4) & 3) == 3)
        {
            if ((bits >> (signPosition - 5) & 1) != 0)
            {
                return double.NaN;
            }

            return isNegative ? double.NegativeInfinity : double.PositiveInfinity;
        }
        else
        {
            // The exponent starts two bits later, and the coefficient has the implied prefix 100.
            coefficientLength -= 2;
            coefficient = (UInt128.One << (coefficientLength + 2)) | (bits & ((UInt128.One << coefficientLength) - 1));
        }

        var exponent = (int)(uint)(bits >> coefficientLength & ((UInt128.One << exponentLength) - 1)) - bias;

        // Parsing the digits rounds once. Multiplying with a power of ten would round twice.
        Span<char> text = stackalloc char[MaxDecimalText];
        text.TryWrite(CultureInfo.InvariantCulture, $"{(isNegative ? "-" : "")}{coefficient}E{exponent}", out var length);
        return double.Parse(text[..length], NumberStyles.Float, CultureInfo.InvariantCulture);
    }
}
