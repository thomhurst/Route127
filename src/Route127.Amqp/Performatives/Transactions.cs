namespace Route127.Amqp;

/// <summary>The target of a link that controls transactions (part 4, section 4.5.1).</summary>
public readonly ref struct AmqpCoordinator
{
    private const int FieldCount = 1;

    /// <summary>The encoded symbols of the capabilities, or empty.</summary>
    public ReadOnlySpan<byte> Capabilities { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpCoordinator Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Coordinator, FieldCount);
        return new AmqpCoordinator
        {
            Capabilities = fields.EncodedSymbols(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Coordinator);
        var list = writer.BeginList();
        writer.WriteSymbols(Capabilities);
        writer.EndList(list, FieldCount);
    }
}

/// <summary>Starts a transaction (part 4, section 4.5.2).</summary>
public readonly ref struct AmqpDeclare
{
    private const int FieldCount = 1;

    /// <summary>The encoded id of a global transaction, or empty.</summary>
    public ReadOnlySpan<byte> GlobalId { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpDeclare Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Declare, FieldCount);
        return new AmqpDeclare
        {
            GlobalId = fields.Encoded(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Declare);
        var list = writer.BeginList();
        writer.WriteEncodedOrNull(GlobalId);
        writer.EndList(list, FieldCount);
    }
}

/// <summary>Ends a transaction (part 4, section 4.5.3).</summary>
public readonly ref struct AmqpDischarge
{
    private const int FieldCount = 2;

    /// <summary>The id of the transaction.</summary>
    public ReadOnlySpan<byte> TransactionId { get; init; }

    /// <summary>Whether the transaction is rolled back.</summary>
    public bool? Fail { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpDischarge Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Discharge, FieldCount);
        return new AmqpDischarge
        {
            TransactionId = fields.RequiredBinary(),
            Fail = fields.OptionalBoolean(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Discharge);
        var list = writer.BeginList();
        writer.WriteBinary(TransactionId);
        writer.WriteBoolean(Fail);
        writer.EndList(list, FieldCount);
    }
}

/// <summary>The outcome of a <see cref="AmqpDeclare"/> (part 4, section 4.5.5).</summary>
public readonly ref struct AmqpDeclared
{
    private const int FieldCount = 1;

    /// <summary>The id of the transaction.</summary>
    public ReadOnlySpan<byte> TransactionId { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpDeclared Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Declared, FieldCount);
        return new AmqpDeclared
        {
            TransactionId = fields.RequiredBinary(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Declared);
        var list = writer.BeginList();
        writer.WriteBinary(TransactionId);
        writer.EndList(list, FieldCount);
    }
}

/// <summary>The state of a delivery that belongs to a transaction (part 4, section 4.5.8).</summary>
public readonly ref struct AmqpTransactionalState
{
    private const int FieldCount = 2;

    /// <summary>The id of the transaction.</summary>
    public ReadOnlySpan<byte> TransactionId { get; init; }

    /// <summary>The encoded outcome that applies when the transaction succeeds, or empty.</summary>
    public ReadOnlySpan<byte> Outcome { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpTransactionalState Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.TransactionalState, FieldCount);
        return new AmqpTransactionalState
        {
            TransactionId = fields.RequiredBinary(),
            Outcome = fields.EncodedComposite(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.TransactionalState);
        var list = writer.BeginList();
        writer.WriteBinary(TransactionId);
        writer.WriteEncodedOrNull(Outcome);
        writer.EndList(list, FieldCount);
    }
}
