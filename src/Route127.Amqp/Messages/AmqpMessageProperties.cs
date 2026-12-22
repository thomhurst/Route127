namespace Route127.Amqp;

/// <summary>The properties section of a message (part 3, section 3.2.4). The spans point into the buffer that was read.</summary>
public readonly ref struct AmqpMessageProperties
{
    private const int FieldCount = 13;

    /// <summary>The encoded message id, or empty. It can be a string, ulong, uuid or binary.</summary>
    public ReadOnlySpan<byte> MessageId { get; init; }

    /// <summary>The user who created the message.</summary>
    public AmqpOptionalBytes UserId { get; init; }

    /// <summary>The address of the node that the message is for.</summary>
    public AmqpOptionalBytes To { get; init; }

    /// <summary>The subject.</summary>
    public AmqpOptionalBytes Subject { get; init; }

    /// <summary>The address of the node for replies.</summary>
    public AmqpOptionalBytes ReplyTo { get; init; }

    /// <summary>The encoded correlation id, or empty. It has the same types as <see cref="MessageId"/>.</summary>
    public ReadOnlySpan<byte> CorrelationId { get; init; }

    /// <summary>The MIME type of the body.</summary>
    public AmqpOptionalBytes ContentType { get; init; }

    /// <summary>The encoding of the body.</summary>
    public AmqpOptionalBytes ContentEncoding { get; init; }

    /// <summary>The expiry time in milliseconds since the Unix epoch.</summary>
    public long? AbsoluteExpiryTime { get; init; }

    /// <summary>The creation time in milliseconds since the Unix epoch.</summary>
    public long? CreationTime { get; init; }

    /// <summary>The group that the message belongs to. Service Bus calls it the session id.</summary>
    public AmqpOptionalBytes GroupId { get; init; }

    /// <summary>The position of the message in its group.</summary>
    public uint? GroupSequence { get; init; }

    /// <summary>The group for replies.</summary>
    public AmqpOptionalBytes ReplyToGroupId { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpMessageProperties Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Properties, FieldCount);
        return new AmqpMessageProperties
        {
            MessageId = fields.Encoded(),
            UserId = fields.OptionalBinary(),
            To = fields.OptionalString(),
            Subject = fields.OptionalString(),
            ReplyTo = fields.OptionalString(),
            CorrelationId = fields.Encoded(),
            ContentType = fields.OptionalSymbol(),
            ContentEncoding = fields.OptionalSymbol(),
            AbsoluteExpiryTime = fields.OptionalTimestamp(),
            CreationTime = fields.OptionalTimestamp(),
            GroupId = fields.OptionalString(),
            GroupSequence = fields.OptionalUInt32(),
            ReplyToGroupId = fields.OptionalString(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Properties);
        var list = writer.BeginList();
        writer.WriteEncodedOrNull(MessageId);
        writer.WriteBinary(UserId);
        writer.WriteString(To);
        writer.WriteString(Subject);
        writer.WriteString(ReplyTo);
        writer.WriteEncodedOrNull(CorrelationId);
        writer.WriteSymbol(ContentType);
        writer.WriteSymbol(ContentEncoding);
        writer.WriteTimestamp(AbsoluteExpiryTime);
        writer.WriteTimestamp(CreationTime);
        writer.WriteString(GroupId);
        writer.WriteUInt32(GroupSequence);
        writer.WriteString(ReplyToGroupId);
        writer.EndList(list, FieldCount);
    }
}
