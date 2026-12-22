namespace Route127.Amqp.Tests.Fuzzing;

/// <summary>
/// A decoded value with its exact type and content, unlike the objects of <see cref="Wire.ReadObject"/>. Two values are
/// equal when a client could not tell them apart, except by the constructors that encode them.
/// </summary>
internal sealed class WireValue
{
    private static readonly WireValue Null = new(AmqpType.Null);
    private static readonly WireValue True = new(AmqpType.Boolean) { Bits = 1 };
    private static readonly WireValue False = new(AmqpType.Boolean);

    private WireValue(AmqpType type)
    {
        Type = type;
    }

    private AmqpType Type { get; }

    /// <summary>A number, or the code of a descriptor.</summary>
    private ulong Bits { get; init; }

    /// <summary>The content of a type with a variable size or more than 8 bytes, or the symbol of a descriptor.</summary>
    private byte[] Bytes { get; init; } = [];

    /// <summary>The elements of a container, the keys and values of a map, or the value after a descriptor.</summary>
    private WireValue[] Children { get; init; } = [];

    /// <summary>For an array, the constructor of its elements without its last byte: their descriptors.</summary>
    private byte[] Descriptors { get; init; } = [];

    /// <summary>For an array, the type of its elements. Null when it has none and does not say it.</summary>
    private AmqpType? ElementType { get; init; }

    /// <summary>
    /// Reads the next value, which must have passed <see cref="AmqpReader.ReadValidatedValue"/>. A decode error is then a
    /// contradiction between two parts of the reader.
    /// </summary>
    /// <exception cref="UnsupportedValueException">The writer or the reader has no method for such a value.</exception>
    public static WireValue Read(ref AmqpReader reader)
    {
        var type = reader.PeekType();
        switch (type)
        {
            case AmqpType.Null:
                return reader.TryReadNull() ? Null : throw new InvalidOperationException("The reader did not read null.");
            case AmqpType.Boolean:
                return reader.ReadBoolean() ? True : False;
            case AmqpType.UByte:
                return new WireValue(type) { Bits = reader.ReadByte() };
            case AmqpType.UShort:
                return new WireValue(type) { Bits = reader.ReadUInt16() };
            case AmqpType.UInt:
                return new WireValue(type) { Bits = reader.ReadUInt32() };
            case AmqpType.ULong:
                return new WireValue(type) { Bits = reader.ReadUInt64() };
            case AmqpType.Byte or AmqpType.Short or AmqpType.Int:
                return new WireValue(type) { Bits = (ulong)reader.ReadInt32() };
            case AmqpType.Long:
                return new WireValue(type) { Bits = (ulong)reader.ReadInt64() };
            case AmqpType.Float:
                return new WireValue(type) { Bits = BitConverter.SingleToUInt32Bits(reader.ReadSingle()) };
            case AmqpType.Double:
                return new WireValue(type) { Bits = BitConverter.DoubleToUInt64Bits(reader.ReadDouble()) };
            case AmqpType.Char:
                return new WireValue(type) { Bits = (ulong)reader.ReadChar().Value };
            case AmqpType.Timestamp:
                return new WireValue(type) { Bits = (ulong)reader.ReadTimestamp() };
            case AmqpType.Uuid:
                return new WireValue(type) { Bytes = reader.ReadGuid().ToByteArray() };
            case AmqpType.Decimal32 or AmqpType.Decimal64 or AmqpType.Decimal128:
                return new WireValue(type) { Bytes = reader.ReadDecimal().ToArray() };
            case AmqpType.Binary:
                return new WireValue(type) { Bytes = reader.ReadBinary().ToArray() };
            case AmqpType.String:
                return new WireValue(type) { Bytes = reader.ReadUtf8().ToArray() };
            case AmqpType.Symbol:
                return new WireValue(type) { Bytes = reader.ReadSymbol().ToArray() };
            case AmqpType.List:
                return new WireValue(type) { Children = ReadAll(reader.ReadList(out var elements), elements) };
            case AmqpType.Map:
                return new WireValue(type) { Children = ReadAll(reader.ReadMap(out var pairs), pairs * 2) };
            case AmqpType.Array:
                return ReadArray(ref reader);
            default:
                return ReadDescribed(ref reader);
        }
    }

    /// <summary>Writes the value again.</summary>
    /// <exception cref="UnsupportedValueException">The writer has no method for such a value.</exception>
    public void Write(ref AmqpWriter writer)
    {
        switch (Type)
        {
            case AmqpType.Null:
                writer.WriteNull();
                break;
            case AmqpType.Boolean:
                writer.WriteBoolean(Bits != 0);
                break;
            case AmqpType.UByte:
                writer.WriteUByte((byte)Bits);
                break;
            case AmqpType.UShort:
                writer.WriteUInt16((ushort)Bits);
                break;
            case AmqpType.UInt:
                writer.WriteUInt32((uint)Bits);
                break;
            case AmqpType.ULong:
                writer.WriteUInt64(Bits);
                break;
            case AmqpType.Byte:
                writer.WriteSByte((sbyte)Bits);
                break;
            case AmqpType.Short:
                writer.WriteInt16((short)Bits);
                break;
            case AmqpType.Int:
                writer.WriteInt32((int)Bits);
                break;
            case AmqpType.Long:
                writer.WriteInt64((long)Bits);
                break;
            case AmqpType.Float:
                writer.WriteSingle(BitConverter.UInt32BitsToSingle((uint)Bits));
                break;
            case AmqpType.Double:
                writer.WriteDouble(BitConverter.UInt64BitsToDouble(Bits));
                break;
            case AmqpType.Char:
                writer.WriteChar(new System.Text.Rune((uint)Bits));
                break;
            case AmqpType.Timestamp:
                writer.WriteTimestamp((long)Bits);
                break;
            case AmqpType.Uuid:
                writer.WriteGuid(new Guid(Bytes));
                break;
            case AmqpType.Decimal32 or AmqpType.Decimal64 or AmqpType.Decimal128:
                writer.WriteDecimal(Bytes);
                break;
            case AmqpType.Binary:
                writer.WriteBinary(Bytes);
                break;
            case AmqpType.String:
                writer.WriteString(Bytes);
                break;
            case AmqpType.Symbol:
                writer.WriteSymbol(Bytes);
                break;
            case AmqpType.List:
                var list = writer.BeginList();
                WriteChildren(ref writer);
                writer.EndList(list, Children.Length);
                break;
            case AmqpType.Map:
                var map = writer.BeginMap();
                WriteChildren(ref writer);
                writer.EndMap(map, Children.Length / 2);
                break;
            case AmqpType.Array:
                WriteArray(ref writer);
                break;
            default:
                if (Bytes.Length > 0)
                {
                    writer.WriteDescriptor(Bytes);
                }
                else
                {
                    writer.WriteDescriptor(Bits);
                }

                WriteChildren(ref writer);
                break;
        }
    }

    /// <summary>Whether the other value has the same type and content, at every level.</summary>
    public bool IsSameAs(WireValue other)
    {
        if (Type != other.Type
            || Bits != other.Bits
            || ElementType != other.ElementType
            || Children.Length != other.Children.Length
            || !Bytes.AsSpan().SequenceEqual(other.Bytes)
            || !Descriptors.AsSpan().SequenceEqual(other.Descriptors))
        {
            return false;
        }

        for (var i = 0; i < Children.Length; i++)
        {
            if (!Children[i].IsSameAs(other.Children[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static WireValue[] ReadAll(AmqpReader reader, int count)
    {
        var values = new WireValue[count];
        for (var i = 0; i < count; i++)
        {
            values[i] = Read(ref reader);
        }

        reader.EnsureEnd();
        return values;
    }

    private static WireValue ReadArray(ref AmqpReader reader)
    {
        var elements = reader.ReadArray(out var count, out var constructor);
        return new WireValue(AmqpType.Array)
        {
            // An empty array has no element whose type could be read.
            ElementType = count == 0 ? null : elements.PeekType(),
            Descriptors = constructor.IsEmpty ? [] : constructor[..^1].ToArray(),
            Children = ReadAll(elements, count),
        };
    }

    private static WireValue ReadDescribed(ref AmqpReader reader)
    {
        ulong code;
        byte[] symbol;
        try
        {
            var descriptor = reader.ReadDescriptor();
            symbol = descriptor.Symbol.ToArray();
            code = descriptor.Code;
        }
        catch (AmqpDecodeException)
        {
            // Validation accepts a descriptor of any type, but only symbols and numbers can be read.
            throw new UnsupportedValueException();
        }

        return new WireValue(AmqpType.Described) { Bits = code, Bytes = symbol, Children = [Read(ref reader)] };
    }

    private void WriteChildren(ref AmqpWriter writer)
    {
        foreach (var child in Children)
        {
            child.Write(ref writer);
        }
    }

    private void WriteArray(ref AmqpWriter writer)
    {
        if (Descriptors.Length > 0)
        {
            throw new UnsupportedValueException();
        }

        switch (ElementType)
        {
            case AmqpType.Int:
                writer.WriteInt32Array(Array.ConvertAll(Children, child => (int)child.Bits));
                break;
            case AmqpType.Long:
                writer.WriteInt64Array(Array.ConvertAll(Children, child => (long)child.Bits));
                break;
            case AmqpType.Timestamp:
                writer.WriteTimestampArray(Array.ConvertAll(Children, child => (long)child.Bits));
                break;
            case AmqpType.Uuid:
                writer.WriteGuidArray(Array.ConvertAll(Children, child => new Guid(child.Bytes)));
                break;
            case AmqpType.String:
                writer.WriteStringArray(Array.ConvertAll(Children, child => System.Text.Encoding.UTF8.GetString(child.Bytes)));
                break;
            case AmqpType.Symbol:
                writer.WriteSymbolArray(Array.ConvertAll(Children, child => System.Text.Encoding.ASCII.GetString(child.Bytes)));
                break;
            default:
                throw new UnsupportedValueException();
        }
    }
}

/// <summary>A valid value that this library cannot write, or whose descriptor it cannot read.</summary>
internal sealed class UnsupportedValueException : Exception;
