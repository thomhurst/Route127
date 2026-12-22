namespace Route127.Amqp;

/// <summary>The header section of a message (part 3, section 3.2.1).</summary>
public readonly ref struct AmqpMessageHeader
{
    private const int FieldCount = 5;

    /// <summary>Creates an instance in which every field has its default.</summary>
    public AmqpMessageHeader()
    {
    }

    /// <summary>Whether the message must survive a restart.</summary>
    public bool Durable { get; init; }

    /// <summary>The priority.</summary>
    public byte Priority { get; init; } = 4;

    /// <summary>The time to live in milliseconds.</summary>
    public uint? TimeToLive { get; init; }

    /// <summary>Whether no other link has acquired the message before.</summary>
    public bool FirstAcquirer { get; init; }

    /// <summary>The number of earlier deliveries that failed.</summary>
    public uint DeliveryCount { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpMessageHeader Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Header, FieldCount);
        return new AmqpMessageHeader
        {
            Durable = fields.Boolean(),
            Priority = fields.UByte(4),
            TimeToLive = fields.OptionalUInt32(),
            FirstAcquirer = fields.Boolean(),
            DeliveryCount = fields.UInt32(0),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Header);
        var list = writer.BeginList();
        writer.WriteBoolean(Durable);
        writer.WriteUByte(Priority);
        writer.WriteUInt32(TimeToLive);
        writer.WriteBoolean(FirstAcquirer);
        writer.WriteUInt32(DeliveryCount);
        writer.EndList(list, FieldCount);
    }
}
