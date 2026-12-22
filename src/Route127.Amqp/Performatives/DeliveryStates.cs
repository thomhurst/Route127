namespace Route127.Amqp;

/// <summary>Tells how much of a delivery has arrived (part 3, section 3.4.1).</summary>
public readonly ref struct AmqpReceived
{
    private const int FieldCount = 2;

    /// <summary>The section that was reached.</summary>
    public uint SectionNumber { get; init; }

    /// <summary>The number of bytes of that section.</summary>
    public ulong SectionOffset { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpReceived Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Received, FieldCount);
        return new AmqpReceived
        {
            SectionNumber = fields.RequiredUInt32(),
            SectionOffset = fields.RequiredUInt64(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Received);
        var list = writer.BeginList();
        writer.WriteUInt32(SectionNumber);
        writer.WriteUInt64(SectionOffset);
        writer.EndList(list, FieldCount);
    }
}

/// <summary>The message was processed (part 3, section 3.4.2).</summary>
public readonly ref struct AmqpAccepted
{
    private const int FieldCount = 0;

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpAccepted Decode(ReadOnlySpan<byte> encoded)
    {
        FieldReader.Open(encoded, AmqpDescriptor.Accepted, FieldCount);
        return default;
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Accepted);
        var list = writer.BeginList();
        writer.EndList(list, FieldCount);
    }

    /// <summary>The encoded form.</summary>
    public static ReadOnlySpan<byte> Encoded => [0x00, 0x53, 0x24, 0x45];
}

/// <summary>The message is invalid (part 3, section 3.4.3).</summary>
public readonly ref struct AmqpRejected
{
    private const int FieldCount = 1;

    /// <summary>The encoded <see cref="AmqpError"/>, or empty.</summary>
    public ReadOnlySpan<byte> Error { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpRejected Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Rejected, FieldCount);
        return new AmqpRejected
        {
            Error = fields.EncodedComposite(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Rejected);
        var list = writer.BeginList();
        writer.WriteEncodedOrNull(Error);
        writer.EndList(list, FieldCount);
    }
}

/// <summary>The message was not processed (part 3, section 3.4.4).</summary>
public readonly ref struct AmqpReleased
{
    private const int FieldCount = 0;

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpReleased Decode(ReadOnlySpan<byte> encoded)
    {
        FieldReader.Open(encoded, AmqpDescriptor.Released, FieldCount);
        return default;
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Released);
        var list = writer.BeginList();
        writer.EndList(list, FieldCount);
    }

    /// <summary>The encoded form.</summary>
    public static ReadOnlySpan<byte> Encoded => [0x00, 0x53, 0x26, 0x45];
}

/// <summary>The message was not processed and has changes (part 3, section 3.4.5).</summary>
public readonly ref struct AmqpModified
{
    private const int FieldCount = 3;

    /// <summary>Whether the delivery counts as failed.</summary>
    public bool? DeliveryFailed { get; init; }

    /// <summary>Whether the message must not be delivered to the link again.</summary>
    public bool? UndeliverableHere { get; init; }

    /// <summary>The encoded map of annotations to merge into the message, or empty.</summary>
    public ReadOnlySpan<byte> MessageAnnotations { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpModified Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Modified, FieldCount);
        return new AmqpModified
        {
            DeliveryFailed = fields.OptionalBoolean(),
            UndeliverableHere = fields.OptionalBoolean(),
            MessageAnnotations = fields.EncodedMap(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Modified);
        var list = writer.BeginList();
        writer.WriteBoolean(DeliveryFailed);
        writer.WriteBoolean(UndeliverableHere);
        writer.WriteEncodedOrNull(MessageAnnotations);
        writer.EndList(list, FieldCount);
    }
}
