namespace Route127.Amqp;

/// <summary>Describes an error (part 2, section 2.8.14). The spans point into the buffer that was read.</summary>
public readonly ref struct AmqpError
{
    private const int FieldCount = 3;

    /// <summary>The symbolic condition, for example <c>amqp:not-found</c>.</summary>
    public ReadOnlySpan<byte> Condition { get; init; }

    /// <summary>Text for people.</summary>
    public AmqpOptionalBytes Description { get; init; }

    /// <summary>The encoded map with details, or empty.</summary>
    public ReadOnlySpan<byte> Info { get; init; }

    /// <summary>Reads the encoded value, which must fill the whole buffer.</summary>
    public static AmqpError Decode(ReadOnlySpan<byte> encoded)
    {
        var fields = FieldReader.Open(encoded, AmqpDescriptor.Error, FieldCount);
        return new AmqpError
        {
            Condition = fields.RequiredSymbol(),
            Description = fields.OptionalString(),
            Info = fields.EncodedMap(),
        };
    }

    /// <summary>Writes the value with all its fields.</summary>
    public void WriteTo(ref AmqpWriter writer)
    {
        writer.WriteDescriptor(AmqpDescriptor.Error);
        var list = writer.BeginList();
        writer.WriteSymbol(Condition);
        writer.WriteString(Description);
        writer.WriteEncodedOrNull(Info);
        writer.EndList(list, FieldCount);
    }

    /// <summary>Writes an error.</summary>
    /// <param name="writer">The output.</param>
    /// <param name="condition">The symbolic condition, for example <c>amqp:not-found</c>.</param>
    /// <param name="description">Text for people, or null.</param>
    /// <param name="info">An encoded map with details, or empty.</param>
    public static void Write(
        ref AmqpWriter writer,
        string condition,
        string? description,
        scoped ReadOnlySpan<byte> info = default)
    {
        writer.WriteDescriptor(AmqpDescriptor.Error);
        var list = writer.BeginList();
        writer.WriteSymbol(condition.AsSpan());
        writer.WriteString(description);
        writer.WriteEncodedOrNull(info);
        writer.EndList(list, FieldCount);
    }
}
