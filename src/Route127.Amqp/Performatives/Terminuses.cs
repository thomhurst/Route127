namespace Route127.Amqp;

/// <summary>The source of a link (part 3, section 3.5.3). The spans point into the buffer that was read.</summary>
public readonly ref struct AmqpSource
{
    private const int FieldCount = 11;

    /// <summary>Creates an instance in which every field has its default.</summary>
    public AmqpSource()
    {
    }

    /// <summary>The address of the source.</summary>
    public AmqpOptionalBytes Address { get; init; }

    /// <summary>What the source keeps: 0 nothing, 1 its configuration, 2 also the state of deliveries.</summary>
    public uint Durable { get; init; }

    /// <summary>When the source starts to expire.</summary>
    public ReadOnlySpan<byte> ExpiryPolicy { get; init; } = "session-end"u8;

    /// <summary>The time in seconds between the start of the expiry and the removal of the source.</summary>
    public uint Timeout { get; init; }

    /// <summary>Whether the other side must create a node for the link.</summary>
    public bool Dynamic { get; init; }

    /// <summary>The encoded map with the properties of the node to create, or empty.</summary>
    public ReadOnlySpan<byte> DynamicNodeProperties { get; init; }

    /// <summary>Whether messages are moved or copied to the link.</summary>
    public AmqpOptionalBytes DistributionMode { get; init; }

    /// <summary>The encoded map of filters, or empty.</summary>
    public ReadOnlySpan<byte> Filter { get; init; }

    /// <summary>The encoded outcome for deliveries that end without one, or empty.</summary>
    public ReadOnlySpan<byte> DefaultOutcome { get; init; }

    /// <summary>The encoded symbols of the outcomes that the link can use, or empty.</summary>
    public ReadOnlySpan<byte> Outcomes { get; init; }

    /// <summary>The encoded symbols of the capabilities, or empty.</summary>
    public ReadOnlySpan<byte> Capabilities { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpSource Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Source, FieldCount);
        return new AmqpSource
        {
            Address = fields.OptionalString(),
            Durable = fields.UInt32(0),
            ExpiryPolicy = fields.Symbol("session-end"u8),
            Timeout = fields.UInt32(0),
            Dynamic = fields.Boolean(),
            DynamicNodeProperties = fields.EncodedMap(),
            DistributionMode = fields.OptionalSymbol(),
            Filter = fields.EncodedMap(),
            DefaultOutcome = fields.EncodedComposite(),
            Outcomes = fields.EncodedSymbols(),
            Capabilities = fields.EncodedSymbols(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Source);
        var list = writer.BeginList();
        writer.WriteString(Address);
        writer.WriteUInt32(Durable);
        writer.WriteSymbol(ExpiryPolicy);
        writer.WriteUInt32(Timeout);
        writer.WriteBoolean(Dynamic);
        writer.WriteEncodedOrNull(DynamicNodeProperties);
        writer.WriteSymbol(DistributionMode);
        writer.WriteEncodedOrNull(Filter);
        writer.WriteEncodedOrNull(DefaultOutcome);
        writer.WriteSymbols(Outcomes);
        writer.WriteSymbols(Capabilities);
        writer.EndList(list, FieldCount);
    }

    /// <summary>The encoded form of a value in which every field is null.</summary>
    public static ReadOnlySpan<byte> EncodedNulls =>
        [0x00, 0x53, 0x28, 0xc0, 0x0c, 0x0b, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40];

    /// <summary>
    /// Writes an encoded source with another filter. Every other field is copied byte for byte, so that the reply to an
    /// attach repeats what the client sent. Fields that were left out at the end become null.
    /// </summary>
    /// <param name="writer">The output.</param>
    /// <param name="encodedSource">The source to copy, or empty for one in which every field is null.</param>
    /// <param name="encodedFilter">The encoded map of filters, or empty for null.</param>
    public static void WriteWithFilter(
        ref AmqpWriter writer,
        scoped ReadOnlySpan<byte> encodedSource,
        scoped ReadOnlySpan<byte> encodedFilter)
    {
        const int filterIndex = 7;

        var reader = new AmqpReader(encodedSource.IsEmpty ? EncodedNulls : encodedSource);
        if (reader.ReadDescriptor().Code != AmqpDescriptor.Source)
        {
            throw DecodeError.UnexpectedDescriptor();
        }

        var fields = reader.ReadList(out var count);
        reader.EnsureEnd();
        if (count > FieldCount)
        {
            throw DecodeError.TooManyFields();
        }

        writer.WriteDescriptor(AmqpDescriptor.Source);
        var list = writer.BeginList();
        for (var i = 0; i < FieldCount; i++)
        {
            var field = fields.AtEnd ? default : fields.ReadEncodedValue();
            writer.WriteEncodedOrNull(i == filterIndex ? encodedFilter : field);
        }

        writer.EndList(list, FieldCount);
    }
}

/// <summary>The target of a link (part 3, section 3.5.4). The spans point into the buffer that was read.</summary>
public readonly ref struct AmqpTarget
{
    private const int FieldCount = 7;

    /// <summary>Creates an instance in which every field has its default.</summary>
    public AmqpTarget()
    {
    }

    /// <summary>The address of the target.</summary>
    public AmqpOptionalBytes Address { get; init; }

    /// <summary>What the target keeps: 0 nothing, 1 its configuration, 2 also the state of deliveries.</summary>
    public uint Durable { get; init; }

    /// <summary>When the target starts to expire.</summary>
    public ReadOnlySpan<byte> ExpiryPolicy { get; init; } = "session-end"u8;

    /// <summary>The time in seconds between the start of the expiry and the removal of the target.</summary>
    public uint Timeout { get; init; }

    /// <summary>Whether the other side must create a node for the link.</summary>
    public bool Dynamic { get; init; }

    /// <summary>The encoded map with the properties of the node to create, or empty.</summary>
    public ReadOnlySpan<byte> DynamicNodeProperties { get; init; }

    /// <summary>The encoded symbols of the capabilities, or empty.</summary>
    public ReadOnlySpan<byte> Capabilities { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpTarget Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Target, FieldCount);
        return new AmqpTarget
        {
            Address = fields.OptionalString(),
            Durable = fields.UInt32(0),
            ExpiryPolicy = fields.Symbol("session-end"u8),
            Timeout = fields.UInt32(0),
            Dynamic = fields.Boolean(),
            DynamicNodeProperties = fields.EncodedMap(),
            Capabilities = fields.EncodedSymbols(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Target);
        var list = writer.BeginList();
        writer.WriteString(Address);
        writer.WriteUInt32(Durable);
        writer.WriteSymbol(ExpiryPolicy);
        writer.WriteUInt32(Timeout);
        writer.WriteBoolean(Dynamic);
        writer.WriteEncodedOrNull(DynamicNodeProperties);
        writer.WriteSymbols(Capabilities);
        writer.EndList(list, FieldCount);
    }

    /// <summary>The encoded form of a value in which every field is null.</summary>
    public static ReadOnlySpan<byte> EncodedNulls =>
        [0x00, 0x53, 0x29, 0xc0, 0x08, 0x07, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40];
}
