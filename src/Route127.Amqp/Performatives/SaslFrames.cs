namespace Route127.Amqp;

/// <summary>Lists the mechanisms that the server supports (part 5, section 5.3.3.1).</summary>
public readonly ref struct SaslMechanisms : IAmqpPerformative
{
    private const int FieldCount = 1;

    /// <summary>The encoded array of mechanism names. It must have at least one.</summary>
    public ReadOnlySpan<byte> Mechanisms { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static SaslMechanisms Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.SaslMechanisms, FieldCount);
        return new SaslMechanisms
        {
            Mechanisms = fields.RequiredEncodedSymbols(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.SaslMechanisms);
        var list = writer.BeginList();
        writer.WriteSymbols(Mechanisms);
        writer.EndList(list, FieldCount);
    }
}

/// <summary>Chooses a mechanism (part 5, section 5.3.3.2). The spans point into the buffer that was read.</summary>
public readonly ref struct SaslInit : IAmqpPerformative
{
    private const int FieldCount = 3;

    /// <summary>The name of the mechanism.</summary>
    public ReadOnlySpan<byte> Mechanism { get; init; }

    /// <summary>The first data for the mechanism. It can contain a key, so never log it.</summary>
    public AmqpOptionalBytes InitialResponse { get; init; }

    /// <summary>The host that the client wants to reach.</summary>
    public AmqpOptionalBytes Hostname { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static SaslInit Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.SaslInit, FieldCount);
        return new SaslInit
        {
            Mechanism = fields.RequiredSymbol(),
            InitialResponse = fields.OptionalBinary(),
            Hostname = fields.OptionalString(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.SaslInit);
        var list = writer.BeginList();
        writer.WriteSymbol(Mechanism);
        writer.WriteBinary(InitialResponse);
        writer.WriteString(Hostname);
        writer.EndList(list, FieldCount);
    }
}

/// <summary>Asks the client for more data (part 5, section 5.3.3.3).</summary>
public readonly ref struct SaslChallenge : IAmqpPerformative
{
    private const int FieldCount = 1;

    /// <summary>The data of the mechanism.</summary>
    public ReadOnlySpan<byte> Challenge { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static SaslChallenge Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.SaslChallenge, FieldCount);
        return new SaslChallenge
        {
            Challenge = fields.RequiredBinary(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.SaslChallenge);
        var list = writer.BeginList();
        writer.WriteBinary(Challenge);
        writer.EndList(list, FieldCount);
    }
}

/// <summary>Answers a challenge (part 5, section 5.3.3.4).</summary>
public readonly ref struct SaslResponse : IAmqpPerformative
{
    private const int FieldCount = 1;

    /// <summary>The data of the mechanism. It can contain a key, so never log it.</summary>
    public ReadOnlySpan<byte> Response { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static SaslResponse Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.SaslResponse, FieldCount);
        return new SaslResponse
        {
            Response = fields.RequiredBinary(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.SaslResponse);
        var list = writer.BeginList();
        writer.WriteBinary(Response);
        writer.EndList(list, FieldCount);
    }
}

/// <summary>Ends the SASL exchange (part 5, section 5.3.3.5).</summary>
public readonly ref struct SaslOutcome : IAmqpPerformative
{
    private const int FieldCount = 2;

    /// <summary>Zero for success, one for refused credentials, and higher numbers for errors of the server.</summary>
    public byte Code { get; init; }

    /// <summary>More data of the mechanism.</summary>
    public AmqpOptionalBytes AdditionalData { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static SaslOutcome Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.SaslOutcome, FieldCount);
        return new SaslOutcome
        {
            Code = fields.RequiredUByte(),
            AdditionalData = fields.OptionalBinary(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.SaslOutcome);
        var list = writer.BeginList();
        writer.WriteUByte(Code);
        writer.WriteBinary(AdditionalData);
        writer.EndList(list, FieldCount);
    }
}
