namespace Route127.Amqp;

/// <summary>Attaches a link to a session (part 2, section 2.7.3). The spans point into the buffer that was read.</summary>
public readonly ref struct AmqpAttach : IAmqpPerformative
{
    private const int FieldCount = 14;

    /// <summary>Creates an instance in which every field has its default.</summary>
    public AmqpAttach()
    {
    }

    /// <summary>The name of the link.</summary>
    public ReadOnlySpan<byte> Name { get; init; }

    /// <summary>The number that identifies the link in later frames of the sender.</summary>
    public uint Handle { get; init; }

    /// <summary>The role of the side that sends the frame: true for the receiver of messages, false for the sender.</summary>
    public bool IsReceiver { get; init; }

    /// <summary>The settlement policy of the sender.</summary>
    public AmqpSenderSettleMode SenderSettleMode { get; init; } = AmqpSenderSettleMode.Mixed;

    /// <summary>The settlement policy of the receiver.</summary>
    public AmqpReceiverSettleMode ReceiverSettleMode { get; init; }

    /// <summary>The encoded <see cref="AmqpSource"/>, or empty.</summary>
    public ReadOnlySpan<byte> Source { get; init; }

    /// <summary>The encoded <see cref="AmqpTarget"/> or <see cref="AmqpCoordinator"/>, or empty.</summary>
    public ReadOnlySpan<byte> Target { get; init; }

    /// <summary>The encoded map of unsettled deliveries, or empty.</summary>
    public ReadOnlySpan<byte> Unsettled { get; init; }

    /// <summary>Whether <see cref="Unsettled"/> is not complete.</summary>
    public bool IncompleteUnsettled { get; init; }

    /// <summary>The initial delivery count. Mandatory when the sender of messages attaches.</summary>
    public uint? InitialDeliveryCount { get; init; }

    /// <summary>The largest message in bytes that the sender of the frame accepts. Null and zero mean no limit.</summary>
    public ulong? MaxMessageSize { get; init; }

    /// <summary>The encoded symbols that the sender supports, or empty. Read them with <see cref="AmqpSymbolReader"/>.</summary>
    public ReadOnlySpan<byte> OfferedCapabilities { get; init; }

    /// <summary>The encoded symbols that the sender would like to use, or empty.</summary>
    public ReadOnlySpan<byte> DesiredCapabilities { get; init; }

    /// <summary>The encoded map of properties, or empty. Read it with <see cref="AmqpMapReader"/>.</summary>
    public ReadOnlySpan<byte> Properties { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpAttach Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Attach, FieldCount);
        return new AmqpAttach
        {
            Name = fields.RequiredString(),
            Handle = fields.RequiredUInt32(),
            IsReceiver = fields.RequiredBoolean(),
            SenderSettleMode = fields.SenderSettleMode(),
            ReceiverSettleMode = fields.OptionalReceiverSettleMode() ?? AmqpReceiverSettleMode.First,
            Source = fields.EncodedComposite(),
            Target = fields.EncodedComposite(),
            Unsettled = fields.EncodedMap(),
            IncompleteUnsettled = fields.Boolean(),
            InitialDeliveryCount = fields.OptionalUInt32(),
            MaxMessageSize = fields.OptionalUInt64(),
            OfferedCapabilities = fields.EncodedSymbols(),
            DesiredCapabilities = fields.EncodedSymbols(),
            Properties = fields.EncodedMap(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Attach);
        var list = writer.BeginList();
        writer.WriteString(Name);
        writer.WriteUInt32(Handle);
        writer.WriteBoolean(IsReceiver);
        writer.WriteUByte((byte)SenderSettleMode);
        writer.WriteUByte((byte)ReceiverSettleMode);
        writer.WriteEncodedOrNull(Source);
        writer.WriteEncodedOrNull(Target);
        writer.WriteEncodedOrNull(Unsettled);
        writer.WriteBoolean(IncompleteUnsettled);
        writer.WriteUInt32(InitialDeliveryCount);
        writer.WriteUInt64(MaxMessageSize);
        writer.WriteSymbols(OfferedCapabilities);
        writer.WriteSymbols(DesiredCapabilities);
        writer.WriteEncodedOrNull(Properties);
        writer.EndList(list, FieldCount);
    }
}

/// <summary>Detaches a link (part 2, section 2.7.7).</summary>
public readonly ref struct AmqpDetach : IAmqpPerformative
{
    private const int FieldCount = 3;

    /// <summary>The link.</summary>
    public uint Handle { get; init; }

    /// <summary>Whether the link is closed for good.</summary>
    public bool Closed { get; init; }

    /// <summary>The encoded <see cref="AmqpError"/>, or empty.</summary>
    public ReadOnlySpan<byte> Error { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpDetach Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Detach, FieldCount);
        return new AmqpDetach
        {
            Handle = fields.RequiredUInt32(),
            Closed = fields.Boolean(),
            Error = fields.EncodedComposite(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Detach);
        var list = writer.BeginList();
        writer.WriteUInt32(Handle);
        writer.WriteBoolean(Closed);
        writer.WriteEncodedOrNull(Error);
        writer.EndList(list, FieldCount);
    }
}
