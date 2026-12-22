namespace Route127.Amqp;

/// <summary>The constructor bytes of the AMQP 1.0 types (part 1, section 1.6).</summary>
public static class FormatCode
{
#pragma warning disable CS1591 // The names are those of the specification.
    public const byte Described = 0x00;
    public const byte Null = 0x40;
    public const byte BooleanTrue = 0x41;
    public const byte BooleanFalse = 0x42;
    public const byte UInt0 = 0x43;
    public const byte ULong0 = 0x44;
    public const byte List0 = 0x45;
    public const byte UByte = 0x50;
    public const byte Byte = 0x51;
    public const byte SmallUInt = 0x52;
    public const byte SmallULong = 0x53;
    public const byte SmallInt = 0x54;
    public const byte SmallLong = 0x55;
    public const byte Boolean = 0x56;
    public const byte UShort = 0x60;
    public const byte Short = 0x61;
    public const byte UInt = 0x70;
    public const byte Int = 0x71;
    public const byte Float = 0x72;
    public const byte Char = 0x73;
    public const byte Decimal32 = 0x74;
    public const byte ULong = 0x80;
    public const byte Long = 0x81;
    public const byte Double = 0x82;
    public const byte Timestamp = 0x83;
    public const byte Decimal64 = 0x84;
    public const byte Decimal128 = 0x94;
    public const byte Uuid = 0x98;
    public const byte Binary8 = 0xa0;
    public const byte String8 = 0xa1;
    public const byte Symbol8 = 0xa3;
    public const byte Binary32 = 0xb0;
    public const byte String32 = 0xb1;
    public const byte Symbol32 = 0xb3;
    public const byte List8 = 0xc0;
    public const byte Map8 = 0xc1;
    public const byte List32 = 0xd0;
    public const byte Map32 = 0xd1;
    public const byte Array8 = 0xe0;
    public const byte Array32 = 0xf0;
#pragma warning restore CS1591

    /// <summary>The width of a value that starts with a size of one byte.</summary>
    internal const int Variable8 = -1;

    /// <summary>The width of a value that starts with a size of four bytes.</summary>
    internal const int Variable32 = -4;

    /// <summary>
    /// Returns the number of bytes after the constructor, or <see cref="Variable8"/> or <see cref="Variable32"/>.
    /// Not for <see cref="Described"/>.
    /// </summary>
    internal static int GetWidth(byte code)
    {
        switch (code)
        {
            case Null or BooleanTrue or BooleanFalse or UInt0 or ULong0 or List0:
                return 0;
            case UByte or Byte or SmallUInt or SmallULong or SmallInt or SmallLong or Boolean:
                return 1;
            case UShort or Short:
                return 2;
            case UInt or Int or Float or Char or Decimal32:
                return 4;
            case ULong or Long or Double or Timestamp or Decimal64:
                return 8;
            case Decimal128 or Uuid:
                return 16;
            case Binary8 or String8 or Symbol8 or List8 or Map8 or Array8:
                return Variable8;
            case Binary32 or String32 or Symbol32 or List32 or Map32 or Array32:
                return Variable32;
            default:
                throw DecodeError.UnknownConstructor();
        }
    }

    internal static AmqpType GetAmqpType(byte code)
    {
        switch (code)
        {
            case Described: return AmqpType.Described;
            case Null: return AmqpType.Null;
            case BooleanTrue or BooleanFalse or Boolean: return AmqpType.Boolean;
            case UByte: return AmqpType.UByte;
            case UShort: return AmqpType.UShort;
            case UInt0 or SmallUInt or UInt: return AmqpType.UInt;
            case ULong0 or SmallULong or ULong: return AmqpType.ULong;
            case Byte: return AmqpType.Byte;
            case Short: return AmqpType.Short;
            case SmallInt or Int: return AmqpType.Int;
            case SmallLong or Long: return AmqpType.Long;
            case Float: return AmqpType.Float;
            case Double: return AmqpType.Double;
            case Decimal32: return AmqpType.Decimal32;
            case Decimal64: return AmqpType.Decimal64;
            case Decimal128: return AmqpType.Decimal128;
            case Char: return AmqpType.Char;
            case Timestamp: return AmqpType.Timestamp;
            case Uuid: return AmqpType.Uuid;
            case Binary8 or Binary32: return AmqpType.Binary;
            case String8 or String32: return AmqpType.String;
            case Symbol8 or Symbol32: return AmqpType.Symbol;
            case List0 or List8 or List32: return AmqpType.List;
            case Map8 or Map32: return AmqpType.Map;
            case Array8 or Array32: return AmqpType.Array;
            default: throw DecodeError.UnknownConstructor();
        }
    }
}
