namespace Route127.Amqp;

/// <summary>Begins a session (part 2, section 2.7.2). The spans point into the buffer that was read.</summary>
public readonly ref struct AmqpBegin : IAmqpPerformative
{
    private const int FieldCount = 8;

    /// <summary>Creates an instance in which every field has its default.</summary>
    public AmqpBegin()
    {
    }

    /// <summary>In a reply, the channel on which the other side began the session.</summary>
    public ushort? RemoteChannel { get; init; }

    /// <summary>The transfer id of the first transfer frame that the sender will send.</summary>
    public uint NextOutgoingId { get; init; }

    /// <summary>The number of transfer frames that the sender can receive.</summary>
    public uint IncomingWindow { get; init; }

    /// <summary>The number of transfer frames that the sender can send.</summary>
    public uint OutgoingWindow { get; init; }

    /// <summary>The highest link handle that the sender accepts.</summary>
    public uint HandleMax { get; init; } = uint.MaxValue;

    /// <summary>The encoded symbols that the sender supports, or empty. Read them with <see cref="AmqpSymbolReader"/>.</summary>
    public ReadOnlySpan<byte> OfferedCapabilities { get; init; }

    /// <summary>The encoded symbols that the sender would like to use, or empty.</summary>
    public ReadOnlySpan<byte> DesiredCapabilities { get; init; }

    /// <summary>The encoded map of properties, or empty. Read it with <see cref="AmqpMapReader"/>.</summary>
    public ReadOnlySpan<byte> Properties { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpBegin Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Begin, FieldCount);
        return new AmqpBegin
        {
            RemoteChannel = fields.OptionalUInt16(),
            NextOutgoingId = fields.RequiredUInt32(),
            IncomingWindow = fields.RequiredUInt32(),
            OutgoingWindow = fields.RequiredUInt32(),
            HandleMax = fields.UInt32(uint.MaxValue),
            OfferedCapabilities = fields.EncodedSymbols(),
            DesiredCapabilities = fields.EncodedSymbols(),
            Properties = fields.EncodedMap(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Begin);
        var list = writer.BeginList();
        writer.WriteUInt16(RemoteChannel);
        writer.WriteUInt32(NextOutgoingId);
        writer.WriteUInt32(IncomingWindow);
        writer.WriteUInt32(OutgoingWindow);
        writer.WriteUInt32(HandleMax);
        writer.WriteSymbols(OfferedCapabilities);
        writer.WriteSymbols(DesiredCapabilities);
        writer.WriteEncodedOrNull(Properties);
        writer.EndList(list, FieldCount);
    }
}

/// <summary>Updates the flow state of a session, and of a link when it has a handle (part 2, section 2.7.4).</summary>
public readonly ref struct AmqpFlow : IAmqpPerformative
{
    private const int FieldCount = 11;

    /// <summary>The transfer id that the sender expects next. Null before it has received the begin frame.</summary>
    public uint? NextIncomingId { get; init; }

    /// <summary>The number of transfer frames that the sender can receive.</summary>
    public uint IncomingWindow { get; init; }

    /// <summary>The transfer id of the next transfer frame that the sender will send.</summary>
    public uint NextOutgoingId { get; init; }

    /// <summary>The number of transfer frames that the sender can send.</summary>
    public uint OutgoingWindow { get; init; }

    /// <summary>The link, or null for the session alone.</summary>
    public uint? Handle { get; init; }

    /// <summary>The delivery count of the link.</summary>
    public uint? DeliveryCount { get; init; }

    /// <summary>The number of deliveries that the receiver can accept.</summary>
    public uint? LinkCredit { get; init; }

    /// <summary>The number of messages that wait at the sender.</summary>
    public uint? Available { get; init; }

    /// <summary>Whether the sender must use up the credit at once or give it back.</summary>
    public bool Drain { get; init; }

    /// <summary>Whether the other side must answer with its own flow state.</summary>
    public bool Echo { get; init; }

    /// <summary>The encoded map of properties, or empty. Read it with <see cref="AmqpMapReader"/>.</summary>
    public ReadOnlySpan<byte> Properties { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpFlow Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Flow, FieldCount);
        return new AmqpFlow
        {
            NextIncomingId = fields.OptionalUInt32(),
            IncomingWindow = fields.RequiredUInt32(),
            NextOutgoingId = fields.RequiredUInt32(),
            OutgoingWindow = fields.RequiredUInt32(),
            Handle = fields.OptionalUInt32(),
            DeliveryCount = fields.OptionalUInt32(),
            LinkCredit = fields.OptionalUInt32(),
            Available = fields.OptionalUInt32(),
            Drain = fields.Boolean(),
            Echo = fields.Boolean(),
            Properties = fields.EncodedMap(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Flow);
        var list = writer.BeginList();
        writer.WriteUInt32(NextIncomingId);
        writer.WriteUInt32(IncomingWindow);
        writer.WriteUInt32(NextOutgoingId);
        writer.WriteUInt32(OutgoingWindow);
        writer.WriteUInt32(Handle);
        writer.WriteUInt32(DeliveryCount);
        writer.WriteUInt32(LinkCredit);
        writer.WriteUInt32(Available);
        writer.WriteBoolean(Drain);
        writer.WriteBoolean(Echo);
        writer.WriteEncodedOrNull(Properties);
        writer.EndList(list, FieldCount);
    }
}

/// <summary>Ends a session (part 2, section 2.7.8).</summary>
public readonly ref struct AmqpEnd : IAmqpPerformative
{
    private const int FieldCount = 1;

    /// <summary>The encoded <see cref="AmqpError"/>, or empty.</summary>
    public ReadOnlySpan<byte> Error { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpEnd Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.End, FieldCount);
        return new AmqpEnd
        {
            Error = fields.EncodedComposite(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.End);
        var list = writer.BeginList();
        writer.WriteEncodedOrNull(Error);
        writer.EndList(list, FieldCount);
    }
}
