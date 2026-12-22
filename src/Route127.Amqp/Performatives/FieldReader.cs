namespace Route127.Amqp;

/// <summary>
/// Reads the fields of a composite type in order. A field that is null or left out at the end has its default.
/// </summary>
internal ref struct FieldReader
{
    private AmqpReader _fields;

    /// <summary>Reads the descriptor and the start of the list, and moves <paramref name="reader"/> past the list.</summary>
    public FieldReader(scoped ref AmqpReader reader, ulong descriptor, int fieldCount)
    {
        if (reader.ReadDescriptor().Code != descriptor)
        {
            throw DecodeError.UnexpectedDescriptor();
        }

        _fields = reader.ReadList(out var count);
        if (count > fieldCount)
        {
            throw DecodeError.TooManyFields();
        }
    }

    /// <summary>Reads a composite type that is the only value in a buffer.</summary>
    public static FieldReader Open(ReadOnlySpan<byte> encoded, ulong descriptor, int fieldCount)
    {
        var reader = new AmqpReader(encoded);
        var fields = new FieldReader(ref reader, descriptor, fieldCount);
        reader.EnsureEnd();
        return fields;
    }

    public bool Boolean(bool defaultValue = false) => HasValue() ? _fields.ReadBoolean() : defaultValue;

    public bool? OptionalBoolean() => HasValue() ? _fields.ReadBoolean() : null;

    public bool RequiredBoolean()
    {
        EnsureValue();
        return _fields.ReadBoolean();
    }

    public byte UByte(byte defaultValue) => HasValue() ? _fields.ReadByte() : defaultValue;

    public byte RequiredUByte()
    {
        EnsureValue();
        return _fields.ReadByte();
    }

    public ushort UInt16(ushort defaultValue) => HasValue() ? _fields.ReadUInt16() : defaultValue;

    public ushort? OptionalUInt16() => HasValue() ? _fields.ReadUInt16() : null;

    public uint UInt32(uint defaultValue) => HasValue() ? _fields.ReadUInt32() : defaultValue;

    public uint? OptionalUInt32() => HasValue() ? _fields.ReadUInt32() : null;

    public uint RequiredUInt32()
    {
        EnsureValue();
        return _fields.ReadUInt32();
    }

    public ulong? OptionalUInt64() => HasValue() ? _fields.ReadUInt64() : null;

    public ulong RequiredUInt64()
    {
        EnsureValue();
        return _fields.ReadUInt64();
    }

    public long? OptionalTimestamp() => HasValue() ? _fields.ReadTimestamp() : null;

    public AmqpOptionalBytes OptionalString() => HasValue() ? _fields.ReadUtf8() : default(AmqpOptionalBytes);

    public ReadOnlySpan<byte> RequiredString()
    {
        EnsureValue();
        return _fields.ReadUtf8();
    }

    public AmqpOptionalBytes OptionalSymbol() => HasValue() ? _fields.ReadSymbol() : default(AmqpOptionalBytes);

    public ReadOnlySpan<byte> Symbol(ReadOnlySpan<byte> defaultValue) => HasValue() ? _fields.ReadSymbol() : defaultValue;

    public ReadOnlySpan<byte> RequiredSymbol()
    {
        EnsureValue();
        return _fields.ReadSymbol();
    }

    public AmqpOptionalBytes OptionalBinary() => HasValue() ? _fields.ReadBinary() : default(AmqpOptionalBytes);

    public ReadOnlySpan<byte> RequiredBinary()
    {
        EnsureValue();
        return _fields.ReadBinary();
    }

    public AmqpSenderSettleMode SenderSettleMode()
    {
        var value = UByte((byte)AmqpSenderSettleMode.Mixed);
        return value <= (byte)AmqpSenderSettleMode.Mixed ? (AmqpSenderSettleMode)value : throw DecodeError.InvalidField();
    }

    public AmqpReceiverSettleMode? OptionalReceiverSettleMode()
    {
        if (!HasValue())
        {
            return null;
        }

        var value = _fields.ReadByte();
        return value <= (byte)AmqpReceiverSettleMode.Second ? (AmqpReceiverSettleMode)value : throw DecodeError.InvalidField();
    }

    /// <summary>Returns a field in its encoded form after checking everything inside it. Empty when the field is null.</summary>
    public ReadOnlySpan<byte> Encoded() => HasValue() ? _fields.ReadValidatedValue() : default;

    /// <summary>Like <see cref="Encoded"/>, for a field that must be a map.</summary>
    public ReadOnlySpan<byte> EncodedMap()
    {
        if (!HasValue())
        {
            return default;
        }

        return _fields.PeekType() == AmqpType.Map ? _fields.ReadValidatedValue() : throw DecodeError.UnexpectedType("a map");
    }

    /// <summary>
    /// Like <see cref="Encoded"/>, for a field that must be a described value. Its descriptor must be a symbol or a number,
    /// because the other types are reserved (part 1, section 1.5).
    /// </summary>
    public ReadOnlySpan<byte> EncodedComposite()
    {
        if (!HasValue())
        {
            return default;
        }

        if (_fields.PeekType() != AmqpType.Described)
        {
            throw DecodeError.UnexpectedType("a described value");
        }

        var encoded = _fields.ReadValidatedValue();
        AmqpDescriptor.Peek(encoded);
        return encoded;
    }

    /// <summary>Like <see cref="Encoded"/>, for a field that allows several symbols.</summary>
    public ReadOnlySpan<byte> EncodedSymbols()
    {
        var encoded = Encoded();
        foreach (var _ in new AmqpSymbolReader(encoded))
        {
            // Reading a symbol checks its type.
        }

        return encoded;
    }

    /// <summary>
    /// Like <see cref="EncodedSymbols"/>, for a mandatory field. Null and an array without elements are both invalid
    /// (part 1, section 1.4).
    /// </summary>
    public ReadOnlySpan<byte> RequiredEncodedSymbols()
    {
        var encoded = EncodedSymbols();
        return new AmqpSymbolReader(encoded).MoveNext() ? encoded : throw DecodeError.MissingField();
    }

    private bool HasValue() => !_fields.AtEnd && !_fields.TryReadNull();

    private void EnsureValue()
    {
        if (!HasValue())
        {
            throw DecodeError.MissingField();
        }
    }
}
