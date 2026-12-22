namespace Route127.Amqp;

/// <summary>Opens a connection (part 2, section 2.7.1). The spans point into the buffer that was read.</summary>
public readonly ref struct AmqpOpen : IAmqpPerformative
{
    private const int FieldCount = 10;

    /// <summary>Creates an instance in which every field has its default.</summary>
    public AmqpOpen()
    {
    }

    /// <summary>The id of the container that sends the frame.</summary>
    public ReadOnlySpan<byte> ContainerId { get; init; }

    /// <summary>The host that the client wants to reach.</summary>
    public AmqpOptionalBytes Hostname { get; init; }

    /// <summary>The largest frame in bytes that the sender accepts.</summary>
    public uint MaxFrameSize { get; init; } = uint.MaxValue;

    /// <summary>The highest channel number that the sender accepts.</summary>
    public ushort ChannelMax { get; init; } = ushort.MaxValue;

    /// <summary>The idle timeout of the sender in milliseconds.</summary>
    public uint? IdleTimeOut { get; init; }

    /// <summary>The encoded symbols of the locales that the sender can use for text, or empty.</summary>
    public ReadOnlySpan<byte> OutgoingLocales { get; init; }

    /// <summary>The encoded symbols of the locales that the sender prefers for text, or empty.</summary>
    public ReadOnlySpan<byte> IncomingLocales { get; init; }

    /// <summary>The encoded symbols that the sender supports, or empty. Read them with <see cref="AmqpSymbolReader"/>.</summary>
    public ReadOnlySpan<byte> OfferedCapabilities { get; init; }

    /// <summary>The encoded symbols that the sender would like to use, or empty.</summary>
    public ReadOnlySpan<byte> DesiredCapabilities { get; init; }

    /// <summary>The encoded map of properties, or empty. Read it with <see cref="AmqpMapReader"/>.</summary>
    public ReadOnlySpan<byte> Properties { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpOpen Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Open, FieldCount);
        return new AmqpOpen
        {
            ContainerId = fields.RequiredString(),
            Hostname = fields.OptionalString(),
            MaxFrameSize = fields.UInt32(uint.MaxValue),
            ChannelMax = fields.UInt16(ushort.MaxValue),
            IdleTimeOut = fields.OptionalUInt32(),
            OutgoingLocales = fields.EncodedSymbols(),
            IncomingLocales = fields.EncodedSymbols(),
            OfferedCapabilities = fields.EncodedSymbols(),
            DesiredCapabilities = fields.EncodedSymbols(),
            Properties = fields.EncodedMap(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Open);
        var list = writer.BeginList();
        writer.WriteString(ContainerId);
        writer.WriteString(Hostname);
        writer.WriteUInt32(MaxFrameSize);
        writer.WriteUInt16(ChannelMax);
        writer.WriteUInt32(IdleTimeOut);
        writer.WriteSymbols(OutgoingLocales);
        writer.WriteSymbols(IncomingLocales);
        writer.WriteSymbols(OfferedCapabilities);
        writer.WriteSymbols(DesiredCapabilities);
        writer.WriteEncodedOrNull(Properties);
        writer.EndList(list, FieldCount);
    }
}

/// <summary>Closes a connection (part 2, section 2.7.9).</summary>
public readonly ref struct AmqpClose : IAmqpPerformative
{
    private const int FieldCount = 1;

    /// <summary>The encoded <see cref="AmqpError"/>, or empty.</summary>
    public ReadOnlySpan<byte> Error { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpClose Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Close, FieldCount);
        return new AmqpClose
        {
            Error = fields.EncodedComposite(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Close);
        var list = writer.BeginList();
        writer.WriteEncodedOrNull(Error);
        writer.EndList(list, FieldCount);
    }
}
