namespace Route127.Amqp;

/// <summary>Transfers a message or a part of it (part 2, section 2.7.5). The spans point into the buffer that was read.</summary>
public readonly ref struct AmqpTransfer : IAmqpPerformative
{
    private const int FieldCount = 11;

    /// <summary>The link.</summary>
    public uint Handle { get; init; }

    /// <summary>The id of the delivery in the session. Mandatory in the first frame of a delivery.</summary>
    public uint? DeliveryId { get; init; }

    /// <summary>The tag of the delivery. Mandatory in the first frame of a delivery, but it can be empty.</summary>
    public AmqpOptionalBytes DeliveryTag { get; init; }

    /// <summary>The format of the message. Zero is a normal message.</summary>
    public uint? MessageFormat { get; init; }

    /// <summary>Whether the sender has settled the delivery.</summary>
    public bool? Settled { get; init; }

    /// <summary>Whether more frames of the delivery follow.</summary>
    public bool More { get; init; }

    /// <summary>The settlement policy of the receiver for this delivery.</summary>
    public AmqpReceiverSettleMode? ReceiverSettleMode { get; init; }

    /// <summary>The encoded delivery state, or empty.</summary>
    public ReadOnlySpan<byte> State { get; init; }

    /// <summary>Whether the delivery is resumed.</summary>
    public bool Resume { get; init; }

    /// <summary>Whether the delivery is aborted.</summary>
    public bool Aborted { get; init; }

    /// <summary>Whether the receiver may delay its answer.</summary>
    public bool Batchable { get; init; }

    /// <summary>Reads the performative at the start of a frame body.</summary>
    /// <param name="frameBody">The performative, followed by the payload.</param>
    /// <param name="payload">The part of the message that the frame carries.</param>
    public static AmqpTransfer Decode(ReadOnlySpan<byte> frameBody, out ReadOnlySpan<byte> payload)
    {
        var reader = new AmqpReader(frameBody);
        var fields = new FieldReader(ref reader, AmqpDescriptor.Transfer, FieldCount);
        payload = frameBody[reader.Consumed..];
        return new AmqpTransfer
        {
            Handle = fields.RequiredUInt32(),
            DeliveryId = fields.OptionalUInt32(),
            DeliveryTag = fields.OptionalBinary(),
            MessageFormat = fields.OptionalUInt32(),
            Settled = fields.OptionalBoolean(),
            More = fields.Boolean(),
            ReceiverSettleMode = fields.OptionalReceiverSettleMode(),
            State = fields.EncodedComposite(),
            Resume = fields.Boolean(),
            Aborted = fields.Boolean(),
            Batchable = fields.Boolean(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Transfer);
        var list = writer.BeginList();
        writer.WriteUInt32(Handle);
        writer.WriteUInt32(DeliveryId);
        writer.WriteBinary(DeliveryTag);
        writer.WriteUInt32(MessageFormat);
        writer.WriteBoolean(Settled);
        writer.WriteBoolean(More);
        if (ReceiverSettleMode is { } mode)
        {
            writer.WriteUByte((byte)mode);
        }
        else
        {
            writer.WriteNull();
        }

        writer.WriteEncodedOrNull(State);
        writer.WriteBoolean(Resume);
        writer.WriteBoolean(Aborted);
        writer.WriteBoolean(Batchable);
        writer.EndList(list, FieldCount);
    }
}

/// <summary>Tells the state of a range of deliveries (part 2, section 2.7.6).</summary>
public readonly ref struct AmqpDisposition : IAmqpPerformative
{
    private const int FieldCount = 6;

    /// <summary>The role of the side that sends the frame: true for the receiver of the messages, false for the sender.</summary>
    public bool IsReceiver { get; init; }

    /// <summary>The first delivery id.</summary>
    public uint First { get; init; }

    /// <summary>The last delivery id. Null means the same as <see cref="First"/>.</summary>
    public uint? Last { get; init; }

    /// <summary>Whether the sender of the frame has settled the deliveries.</summary>
    public bool Settled { get; init; }

    /// <summary>The encoded delivery state, or empty.</summary>
    public ReadOnlySpan<byte> State { get; init; }

    /// <summary>Whether the other side may delay its answer.</summary>
    public bool Batchable { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpDisposition Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Disposition, FieldCount);
        return new AmqpDisposition
        {
            IsReceiver = fields.RequiredBoolean(),
            First = fields.RequiredUInt32(),
            Last = fields.OptionalUInt32(),
            Settled = fields.Boolean(),
            State = fields.EncodedComposite(),
            Batchable = fields.Boolean(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Disposition);
        var list = writer.BeginList();
        writer.WriteBoolean(IsReceiver);
        writer.WriteUInt32(First);
        writer.WriteUInt32(Last);
        writer.WriteBoolean(Settled);
        writer.WriteEncodedOrNull(State);
        writer.WriteBoolean(Batchable);
        writer.EndList(list, FieldCount);
    }
}
