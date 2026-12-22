namespace Route127.Amqp;

/// <summary>Reads an encoded map one pair at a time, without building a dictionary.</summary>
/// <remarks>Checks the values only as far as <see cref="AmqpReader.ReadEncodedValue"/> does.</remarks>
public ref struct AmqpMapReader
{
    private AmqpReader _pairs;

    /// <summary>Reads a map.</summary>
    /// <param name="encoded">
    /// An encoded map, or a described one such as a whole message section. An empty span and null are a map without pairs.
    /// </param>
    public AmqpMapReader(ReadOnlySpan<byte> encoded)
    {
        if (encoded.IsEmpty)
        {
            return;
        }

        var reader = new AmqpReader(encoded);
        if (reader.PeekType() == AmqpType.Described)
        {
            reader.ReadDescriptor();
        }

        if (!reader.TryReadNull())
        {
            _pairs = reader.ReadMap(out var count);
            Count = count;
        }

        reader.EnsureEnd();
    }

    /// <summary>The number of pairs in the map.</summary>
    public int Count { get; }

    /// <summary>The encoded key of the current pair.</summary>
    public ReadOnlySpan<byte> Key { get; private set; }

    /// <summary>The encoded value of the current pair.</summary>
    public ReadOnlySpan<byte> Value { get; private set; }

    /// <summary>Moves to the next pair. Returns false at the end.</summary>
    public bool MoveNext()
    {
        if (_pairs.AtEnd)
        {
            return false;
        }

        Key = _pairs.ReadEncodedValue();
        Value = _pairs.ReadEncodedValue();
        return true;
    }

    /// <summary>Whether the current key is a symbol or string with this text.</summary>
    public readonly bool KeyEquals(ReadOnlySpan<byte> utf8)
    {
        var reader = new AmqpReader(Key);
        return reader.PeekType() is AmqpType.Symbol or AmqpType.String && reader.ReadUtf8().SequenceEqual(utf8);
    }

    /// <summary>Finds the first pair whose key is a symbol or string with this text.</summary>
    /// <param name="encoded">The map, as for the constructor.</param>
    /// <param name="key">The text of the key.</param>
    /// <param name="value">The encoded value, or empty.</param>
    public static bool TryFind(ReadOnlySpan<byte> encoded, scoped ReadOnlySpan<byte> key, out ReadOnlySpan<byte> value)
    {
        var reader = new AmqpMapReader(encoded);
        while (reader.MoveNext())
        {
            if (reader.KeyEquals(key))
            {
                value = reader.Value;
                return true;
            }
        }

        value = default;
        return false;
    }
}
