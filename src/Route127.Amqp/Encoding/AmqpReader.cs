using System.Buffers.Binary;
using System.Text;
using System.Text.Unicode;

namespace Route127.Amqp;

/// <summary>
/// Reads encoded AMQP values one after the other, without allocating. A reader covers either a sequence of values, or the
/// elements of one list, map or array.
/// </summary>
/// <remarks>
/// <para>
/// Every problem in the input is reported as <see cref="AmqpDecodeException"/>. After that, the position is undefined.
/// </para>
/// <para>
/// Reading is lazy: <see cref="Skip"/> and <see cref="ReadEncodedValue"/> check that a value stays inside the buffer but
/// not what is inside it, and <see cref="AmqpLimits.MaxZeroWidthElements"/> applies to one array at a time. Code that
/// walks into nested values of any shape must first use <see cref="ReadValidatedValue"/> or <see cref="Validate"/>, which
/// apply every limit to the value as a whole. The performative types already do that for the fields that they expose encoded.
/// </para>
/// </remarks>
public ref struct AmqpReader
{
    private readonly ReadOnlySpan<byte> _buffer;

    // The number of containers and described values around the values of this reader.
    private readonly int _depth;

    // In an array, the constructor that all elements share. Otherwise zero.
    private readonly byte _elementCode;

    private int _position;

    // The number of elements that are left, or negative when the buffer is not a container.
    private int _remaining;

    // The number of descriptors that were read before the current value.
    private int _descriptors;

    /// <summary>Reads the values in a buffer.</summary>
    public AmqpReader(ReadOnlySpan<byte> buffer)
        : this(buffer, depth: 0, count: -1, elementCode: 0)
    {
    }

    private AmqpReader(ReadOnlySpan<byte> buffer, int depth, int count, byte elementCode)
    {
        _buffer = buffer;
        _depth = depth;
        _remaining = count;
        _elementCode = elementCode;
    }

    /// <summary>Whether every value has been read.</summary>
    public readonly bool AtEnd => _remaining == 0 || (_remaining < 0 && _position == _buffer.Length);

    /// <summary>The number of bytes that have been read.</summary>
    public readonly int Consumed => _position;

    /// <summary>
    /// The bytes that have not been read. For the pairs of a map, these are the encoded pairs that are left, without the
    /// map around them.
    /// </summary>
    public readonly ReadOnlySpan<byte> Remaining => _buffer[_position..];

    /// <summary>
    /// Returns the type of the next value. The elements of an array of described values have the type of the value inside.
    /// </summary>
    public readonly AmqpType PeekType() => FormatCode.GetAmqpType(PeekCode());

    /// <summary>Checks that every value has been read.</summary>
    public readonly void EnsureEnd()
    {
        if (!AtEnd)
        {
            throw DecodeError.TrailingBytes();
        }
    }

    /// <summary>Skips the next value if it is null. Returns false, without any effect, for another value or at the end.</summary>
    public bool TryReadNull()
    {
        if (AtEnd || PeekCode() != FormatCode.Null)
        {
            return false;
        }

        ReadCode();
        EndValue();
        return true;
    }

    /// <summary>Reads a boolean.</summary>
    public bool ReadBoolean()
    {
        bool value;
        switch (ReadCode())
        {
            case FormatCode.BooleanTrue:
                value = true;
                break;
            case FormatCode.BooleanFalse:
                value = false;
                break;
            case FormatCode.Boolean:
                var data = Take(1)[0];
                if (data > 1)
                {
                    throw DecodeError.InvalidBoolean();
                }

                value = data == 1;
                break;
            default:
                throw DecodeError.UnexpectedType("a boolean");
        }

        EndValue();
        return value;
    }

    /// <summary>Reads an integer of any type that fits into a <see cref="byte"/>.</summary>
    public byte ReadByte()
    {
        var value = ReadInteger(out var isLarge);
        return !isLarge && value is >= 0 and <= byte.MaxValue ? (byte)value : throw DecodeError.OutOfRange("ubyte");
    }

    /// <summary>Reads an integer of any type that fits into a <see cref="ushort"/>.</summary>
    public ushort ReadUInt16()
    {
        var value = ReadInteger(out var isLarge);
        return !isLarge && value is >= 0 and <= ushort.MaxValue ? (ushort)value : throw DecodeError.OutOfRange("ushort");
    }

    /// <summary>Reads an integer of any type that fits into a <see cref="uint"/>.</summary>
    public uint ReadUInt32()
    {
        var value = ReadInteger(out var isLarge);
        return !isLarge && value is >= 0 and <= uint.MaxValue ? (uint)value : throw DecodeError.OutOfRange("uint");
    }

    /// <summary>Reads an integer of any type that is not negative.</summary>
    public ulong ReadUInt64()
    {
        var value = ReadInteger(out var isLarge);
        return isLarge || value >= 0 ? (ulong)value : throw DecodeError.OutOfRange("ulong");
    }

    /// <summary>Reads an integer of any type that fits into an <see cref="int"/>.</summary>
    public int ReadInt32()
    {
        var value = ReadInteger(out var isLarge);
        return !isLarge && value is >= int.MinValue and <= int.MaxValue ? (int)value : throw DecodeError.OutOfRange("int");
    }

    /// <summary>Reads an integer of any type that fits into a <see cref="long"/>.</summary>
    public long ReadInt64()
    {
        var value = ReadInteger(out var isLarge);
        return !isLarge ? value : throw DecodeError.OutOfRange("long");
    }

    /// <summary>
    /// Reads an integer like <see cref="ReadInt64"/>, and also accepts a float or double with a whole value. JavaScript
    /// has a single number type, so its clients can send either.
    /// </summary>
    public long ReadWholeNumber()
    {
        if (PeekType() is not (AmqpType.Float or AmqpType.Double))
        {
            return ReadInt64();
        }

        var value = ReadDouble();

        // The upper bound is 2^63. It is exact as a double, while long.MaxValue is not. NaN fails every comparison.
        return value is >= long.MinValue and < 9223372036854775808d && Math.Truncate(value) == value
            ? (long)value
            : throw DecodeError.OutOfRange("long");
    }

    /// <summary>Reads a float.</summary>
    public float ReadSingle()
    {
        if (ReadCode() != FormatCode.Float)
        {
            throw DecodeError.UnexpectedType("a float");
        }

        var value = BinaryPrimitives.ReadSingleBigEndian(Take(4));
        EndValue();
        return value;
    }

    /// <summary>Reads a double or a float.</summary>
    public double ReadDouble()
    {
        double value;
        switch (ReadCode())
        {
            case FormatCode.Double:
                value = BinaryPrimitives.ReadDoubleBigEndian(Take(8));
                break;
            case FormatCode.Float:
                value = BinaryPrimitives.ReadSingleBigEndian(Take(4));
                break;
            default:
                throw DecodeError.UnexpectedType("a double");
        }

        EndValue();
        return value;
    }

    /// <summary>Reads the raw 4, 8 or 16 bytes of a decimal32, decimal64 or decimal128.</summary>
    public ReadOnlySpan<byte> ReadDecimal()
    {
        var code = ReadCode();
        if (code is not (FormatCode.Decimal32 or FormatCode.Decimal64 or FormatCode.Decimal128))
        {
            throw DecodeError.UnexpectedType("a decimal");
        }

        var value = Take(FormatCode.GetWidth(code));
        EndValue();
        return value;
    }

    /// <summary>Reads a char, which can be any Unicode scalar value.</summary>
    public Rune ReadChar()
    {
        if (ReadCode() != FormatCode.Char)
        {
            throw DecodeError.UnexpectedType("a char");
        }

        if (!Rune.TryCreate(BinaryPrimitives.ReadUInt32BigEndian(Take(4)), out var value))
        {
            throw DecodeError.InvalidChar();
        }

        EndValue();
        return value;
    }

    /// <summary>
    /// Reads a timestamp as milliseconds since the Unix epoch. <see cref="AmqpTimestamp.ToDateTime"/> converts it.
    /// </summary>
    public long ReadTimestamp()
    {
        if (ReadCode() != FormatCode.Timestamp)
        {
            throw DecodeError.UnexpectedType("a timestamp");
        }

        var value = BinaryPrimitives.ReadInt64BigEndian(Take(8));
        EndValue();
        return value;
    }

    /// <summary>Reads a uuid.</summary>
    public Guid ReadGuid()
    {
        if (ReadCode() != FormatCode.Uuid)
        {
            throw DecodeError.UnexpectedType("a uuid");
        }

        var value = new Guid(Take(16), bigEndian: true);
        EndValue();
        return value;
    }

    /// <summary>Reads a binary.</summary>
    public ReadOnlySpan<byte> ReadBinary()
    {
        var value = ReadCode() switch
        {
            FormatCode.Binary8 => Take(TakeSize8()),
            FormatCode.Binary32 => Take(TakeSize32()),
            _ => throw DecodeError.UnexpectedType("a binary"),
        };
        EndValue();
        return value;
    }

    /// <summary>Reads a string or a symbol as UTF-8. Clients do not always use the type that the specification asks for.</summary>
    public ReadOnlySpan<byte> ReadUtf8()
    {
        var value = ReadText(out var isSymbol);
        if (isSymbol ? !Ascii.IsValid(value) : !Utf8.IsValid(value))
        {
            throw isSymbol ? DecodeError.InvalidSymbol() : DecodeError.InvalidUtf8();
        }

        return value;
    }

    /// <summary>Reads a symbol, or a string that would be a valid symbol, as ASCII.</summary>
    public ReadOnlySpan<byte> ReadSymbol()
    {
        var value = ReadText(out _);
        return Ascii.IsValid(value) ? value : throw DecodeError.InvalidSymbol();
    }

    /// <summary>Reads a string or a symbol into a new <see cref="string"/>.</summary>
    public string ReadString() => Encoding.UTF8.GetString(ReadUtf8());

    /// <summary>Reads the start of a list and moves past it. The elements are read with the returned reader.</summary>
    /// <param name="count">The number of elements.</param>
    public AmqpReader ReadList(out int count)
    {
        var depth = GetInnerDepth();
        ReadOnlySpan<byte> body;
        switch (ReadCode())
        {
            case FormatCode.List0:
                count = 0;
                body = default;
                break;
            case FormatCode.List8:
                body = TakeCompound8(out count);
                break;
            case FormatCode.List32:
                body = TakeCompound32(out count);
                break;
            default:
                throw DecodeError.UnexpectedType("a list");
        }

        CheckElementCount(count, body);
        EndValue();
        return new AmqpReader(body, depth, count, elementCode: 0);
    }

    /// <summary>
    /// Reads the start of a map and moves past it. The returned reader gives each key, followed by its value.
    /// <see cref="AmqpMapReader"/> is easier to use for looking up keys.
    /// </summary>
    /// <param name="count">The number of pairs.</param>
    public AmqpReader ReadMap(out int count)
    {
        var depth = GetInnerDepth();
        var body = ReadCode() switch
        {
            FormatCode.Map8 => TakeCompound8(out count),
            FormatCode.Map32 => TakeCompound32(out count),
            _ => throw DecodeError.UnexpectedType("a map"),
        };

        if ((count & 1) != 0)
        {
            throw DecodeError.OddMapCount();
        }

        CheckElementCount(count, body);
        EndValue();
        var reader = new AmqpReader(body, depth, count, elementCode: 0);
        count /= 2;
        return reader;
    }

    /// <summary>Reads the start of an array and moves past it. The elements are read with the returned reader.</summary>
    /// <param name="count">The number of elements.</param>
    public AmqpReader ReadArray(out int count) => ReadArray(out count, out _);

    /// <summary>Reads the start of an array and moves past it. The elements are read with the returned reader.</summary>
    /// <param name="count">The number of elements.</param>
    /// <param name="constructor">
    /// The encoded constructor that the elements share. For described elements it contains their descriptors: a zero byte
    /// and a value for each. Empty when an empty array has none.
    /// </param>
    public AmqpReader ReadArray(out int count, out ReadOnlySpan<byte> constructor)
    {
        var depth = GetInnerDepth();
        var body = ReadCode() switch
        {
            FormatCode.Array8 => TakeCompound8(out count),
            FormatCode.Array32 => TakeCompound32(out count),
            _ => throw DecodeError.UnexpectedType("an array"),
        };

        EndValue();

        if (body.IsEmpty)
        {
            // The .NET encoder leaves out the constructor of an empty array.
            constructor = default;
            return count == 0 ? default : throw DecodeError.Truncated();
        }

        var position = 0;
        var code = SkipDescriptors(body, ref position, ref depth);
        constructor = body[..position];
        body = body[position..];

        var width = FormatCode.GetWidth(code);
        if (width >= 0)
        {
            if ((long)count * width != body.Length)
            {
                throw (long)count * width > body.Length ? DecodeError.CountTooLarge() : DecodeError.SizeMismatch();
            }
        }
        else if ((long)count * -width > body.Length)
        {
            throw DecodeError.CountTooLarge();
        }
        else if (count == 0 && !body.IsEmpty)
        {
            throw DecodeError.SizeMismatch();
        }

        return new AmqpReader(body, depth, count, code);
    }

    /// <summary>
    /// Reads the descriptor of a described value. The next read returns the value that it describes. Not for the elements
    /// of an array, which share one descriptor.
    /// </summary>
    public AmqpDescriptor ReadDescriptor()
    {
        if (PeekCode() != FormatCode.Described)
        {
            throw DecodeError.UnexpectedType("a described value");
        }

        _position++;
        CountDescriptor();

        var reader = new AmqpReader(_buffer[_position..]);
        var descriptor = reader.PeekType() is AmqpType.Symbol or AmqpType.String
            ? new AmqpDescriptor(reader.ReadSymbol())
            : new AmqpDescriptor(reader.ReadUInt64());
        _position += reader._position;
        return descriptor;
    }

    /// <summary>Skips the next value with its descriptors, and checks only that it stays inside the buffer.</summary>
    public void Skip()
    {
        var code = ReadCode();
        if (code == FormatCode.Described)
        {
            _position--;
            _position = SkipValue(_buffer, _position, _depth + _descriptors);
        }
        else
        {
            _position = SkipPayload(_buffer, _position, code);
        }

        EndValue();
    }

    /// <summary>
    /// Returns the next value in its encoded form, with its descriptors, and moves past it. Checks only that it stays
    /// inside the buffer. Not for the elements of an array, because they have no constructor of their own.
    /// </summary>
    public ReadOnlySpan<byte> ReadEncodedValue()
    {
        ThrowIfArray();
        var start = _position;
        Skip();
        return _buffer[start.._position];
    }

    /// <summary>
    /// Like <see cref="ReadEncodedValue"/>, but checks everything inside the value and applies every limit to it.
    /// </summary>
    public ReadOnlySpan<byte> ReadValidatedValue()
    {
        ThrowIfArray();
        var start = _position;
        var zeroWidth = 0;
        ValidateNext(ref zeroWidth);
        return _buffer[start.._position];
    }

    /// <summary>Checks that a buffer holds exactly one value, everything inside the value, and every limit.</summary>
    public static void Validate(ReadOnlySpan<byte> encoded)
    {
        var reader = new AmqpReader(encoded);
        reader.ReadValidatedValue();
        reader.EnsureEnd();
    }

    private readonly void ThrowIfArray()
    {
        if (_elementCode != 0)
        {
            throw new InvalidOperationException("The elements of an array have no encoded form of their own.");
        }
    }

    private void ValidateNext(ref int zeroWidth)
    {
        while (PeekCode() == FormatCode.Described)
        {
            _position++;
            CountDescriptor();
            _position += ValidateDescriptor(_buffer[_position..], _depth + _descriptors, ref zeroWidth);
        }

        AmqpReader elements;
        switch (PeekType())
        {
            case AmqpType.List:
                elements = ReadList(out _);
                break;
            case AmqpType.Map:
                elements = ReadMap(out _);
                break;
            case AmqpType.Array:
                ValidateArray(ref zeroWidth);
                return;
            case AmqpType.Boolean:
                ReadBoolean();
                return;
            case AmqpType.Char:
                ReadChar();
                return;
            case AmqpType.String or AmqpType.Symbol:
                ReadUtf8();
                return;
            default:
                Skip();
                return;
        }

        while (!elements.AtEnd)
        {
            elements.ValidateNext(ref zeroWidth);
        }
    }

    private void ValidateArray(ref int zeroWidth)
    {
        var depth = GetInnerDepth();
        var elements = ReadArray(out var count, out var constructor);

        for (var position = 0; position < constructor.Length && constructor[position] == FormatCode.Described;)
        {
            position++;
            position += ValidateDescriptor(constructor[position..], ++depth, ref zeroWidth);
        }

        switch (elements._elementCode)
        {
            case FormatCode.Null or FormatCode.BooleanTrue or FormatCode.BooleanFalse or FormatCode.UInt0 or FormatCode.ULong0
                or FormatCode.List0:
                if (elements._elementCode == FormatCode.List0 && count > 0)
                {
                    elements.GetInnerDepth();
                }

                zeroWidth += count;
                if (zeroWidth > AmqpLimits.MaxZeroWidthElements)
                {
                    throw DecodeError.TooManyZeroWidthElements();
                }

                return;
            case FormatCode.Boolean or FormatCode.Char:
                break;
            case var code when count == 0 || FormatCode.GetWidth(code) > 0:
                // ReadArray has already compared the count with the size.
                return;
        }

        while (!elements.AtEnd)
        {
            elements.ValidateNext(ref zeroWidth);
        }
    }

    private static int ValidateDescriptor(ReadOnlySpan<byte> buffer, int depth, ref int zeroWidth)
    {
        var reader = new AmqpReader(buffer, depth, count: -1, elementCode: 0);
        reader.ValidateNext(ref zeroWidth);
        return reader._position;
    }

    private static int SkipValue(ReadOnlySpan<byte> buffer, int position, int depth)
    {
        var code = SkipDescriptors(buffer, ref position, ref depth);
        return SkipPayload(buffer, position, code);
    }

    /// <summary>Moves past the constructor, including any descriptors, and returns its last byte.</summary>
    private static byte SkipDescriptors(ReadOnlySpan<byte> buffer, ref int position, ref int depth)
    {
        while (true)
        {
            if (position >= buffer.Length)
            {
                throw DecodeError.Truncated();
            }

            var code = buffer[position++];
            if (code != FormatCode.Described)
            {
                return code;
            }

            // The limit also bounds the recursion, which happens for a descriptor that is itself described.
            if (++depth > AmqpLimits.MaxDepth)
            {
                throw DecodeError.TooDeep();
            }

            position = SkipValue(buffer, position, depth);
        }
    }

    private static int SkipPayload(ReadOnlySpan<byte> buffer, int position, byte code)
    {
        var width = FormatCode.GetWidth(code);
        var available = buffer.Length - position;
        if (width < 0)
        {
            var prefix = -width;
            if (available < prefix)
            {
                throw DecodeError.Truncated();
            }

            var size = prefix == 1 ? buffer[position] : BinaryPrimitives.ReadUInt32BigEndian(buffer[position..]);
            position += prefix;
            available -= prefix;
            if (size > (uint)available)
            {
                throw DecodeError.SizeTooLarge();
            }

            return position + (int)size;
        }

        return width <= available ? position + width : throw DecodeError.Truncated();
    }

    /// <summary>
    /// Reads any integer. <paramref name="isLarge"/> means that the result holds the bits of an unsigned value above
    /// <see cref="long.MaxValue"/>.
    /// </summary>
    private long ReadInteger(out bool isLarge)
    {
        isLarge = false;
        long value;
        switch (ReadCode())
        {
            case FormatCode.UInt0 or FormatCode.ULong0:
                value = 0;
                break;
            case FormatCode.SmallUInt or FormatCode.SmallULong or FormatCode.UByte:
                value = Take(1)[0];
                break;
            case FormatCode.UInt:
                value = BinaryPrimitives.ReadUInt32BigEndian(Take(4));
                break;
            case FormatCode.ULong:
                value = BinaryPrimitives.ReadInt64BigEndian(Take(8));
                isLarge = value < 0;
                break;
            case FormatCode.UShort:
                value = BinaryPrimitives.ReadUInt16BigEndian(Take(2));
                break;
            case FormatCode.SmallInt or FormatCode.SmallLong or FormatCode.Byte:
                value = (sbyte)Take(1)[0];
                break;
            case FormatCode.Short:
                value = BinaryPrimitives.ReadInt16BigEndian(Take(2));
                break;
            case FormatCode.Int:
                value = BinaryPrimitives.ReadInt32BigEndian(Take(4));
                break;
            case FormatCode.Long:
                value = BinaryPrimitives.ReadInt64BigEndian(Take(8));
                break;
            default:
                throw DecodeError.UnexpectedType("an integer");
        }

        EndValue();
        return value;
    }

    private ReadOnlySpan<byte> ReadText(out bool isSymbol)
    {
        var code = ReadCode();
        isSymbol = code is FormatCode.Symbol8 or FormatCode.Symbol32;
        var value = code switch
        {
            FormatCode.String8 or FormatCode.Symbol8 => Take(TakeSize8()),
            FormatCode.String32 or FormatCode.Symbol32 => Take(TakeSize32()),
            _ => throw DecodeError.UnexpectedType("a string or symbol"),
        };
        EndValue();
        return value;
    }

    private readonly byte PeekCode()
    {
        if (_remaining == 0)
        {
            throw DecodeError.NoMoreElements();
        }

        if (_elementCode != 0)
        {
            return _elementCode;
        }

        return _position < _buffer.Length ? _buffer[_position] : throw DecodeError.Truncated();
    }

    private byte ReadCode()
    {
        var code = PeekCode();
        if (_elementCode == 0)
        {
            _position++;
        }

        return code;
    }

    /// <summary>Must follow every value. Checks that the last element ends where its container ends.</summary>
    private void EndValue()
    {
        _descriptors = 0;
        if (_remaining > 0 && --_remaining == 0 && _position != _buffer.Length)
        {
            throw DecodeError.SizeMismatch();
        }
    }

    private void CountDescriptor()
    {
        if (_depth + ++_descriptors > AmqpLimits.MaxDepth)
        {
            throw DecodeError.TooDeep();
        }
    }

    /// <summary>Returns the depth of the elements of the next value.</summary>
    private readonly int GetInnerDepth()
    {
        var depth = _depth + _descriptors + 1;
        return depth <= AmqpLimits.MaxDepth ? depth : throw DecodeError.TooDeep();
    }

    private ReadOnlySpan<byte> Take(int length)
    {
        if (length > _buffer.Length - _position)
        {
            throw DecodeError.Truncated();
        }

        var value = _buffer.Slice(_position, length);
        _position += length;
        return value;
    }

    private int TakeSize8() => CheckSize(Take(1)[0]);

    private int TakeSize32() => CheckSize(BinaryPrimitives.ReadUInt32BigEndian(Take(4)));

    private readonly int CheckSize(uint size) =>
        size <= (uint)(_buffer.Length - _position) ? (int)size : throw DecodeError.SizeTooLarge();

    private ReadOnlySpan<byte> TakeCompound8(out int count)
    {
        var content = Take(TakeSize8());
        if (content.IsEmpty)
        {
            throw DecodeError.Truncated();
        }

        count = content[0];
        return content[1..];
    }

    private ReadOnlySpan<byte> TakeCompound32(out int count)
    {
        var content = Take(TakeSize32());
        if (content.Length < 4)
        {
            throw DecodeError.Truncated();
        }

        var value = BinaryPrimitives.ReadUInt32BigEndian(content);
        if (value > AmqpLimits.MaxElements)
        {
            throw DecodeError.TooManyElements();
        }

        count = (int)value;
        return content[4..];
    }

    /// <summary>Checks the count of a list or map, in which every element has at least its constructor.</summary>
    private static void CheckElementCount(int count, ReadOnlySpan<byte> body)
    {
        if (count > body.Length)
        {
            throw DecodeError.CountTooLarge();
        }

        if (count == 0 && !body.IsEmpty)
        {
            throw DecodeError.SizeMismatch();
        }
    }
}
