namespace Route127.Amqp;

/// <summary>
/// The bytes of a string, symbol or binary field that can be null. An empty value is different from null: the .NET SDK
/// sends empty delivery tags, for example.
/// </summary>
public readonly ref struct AmqpOptionalBytes
{
    /// <summary>Creates a value that is not null.</summary>
    public AmqpOptionalBytes(ReadOnlySpan<byte> value)
    {
        Value = value;
        HasValue = true;
    }

    /// <summary>Whether the field is present and not null.</summary>
    public bool HasValue { get; }

    /// <summary>The bytes without constructor and length. Empty when the field is null.</summary>
    public ReadOnlySpan<byte> Value { get; }

    /// <summary>Creates a value that is not null.</summary>
    public static implicit operator AmqpOptionalBytes(ReadOnlySpan<byte> value) => new(value);
}
