namespace Route127.Amqp;

/// <summary>The type of an encoded value, whichever of its constructors was used.</summary>
public enum AmqpType : byte
{
#pragma warning disable CS1591 // The names are those of the specification.
    Null,
    Boolean,
    UByte,
    UShort,
    UInt,
    ULong,
    Byte,
    Short,
    Int,
    Long,
    Float,
    Double,
    Decimal32,
    Decimal64,
    Decimal128,
    Char,
    Timestamp,
    Uuid,
    Binary,
    String,
    Symbol,
    List,
    Map,
    Array,
    Described,
#pragma warning restore CS1591
}
