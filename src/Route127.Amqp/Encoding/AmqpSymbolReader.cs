namespace Route127.Amqp;

/// <summary>
/// Reads a field that allows several symbols, for example the capabilities of a link. Clients can send an array, a single
/// symbol or null.
/// </summary>
public ref struct AmqpSymbolReader
{
    private AmqpReader _symbols;

    /// <summary>Reads the symbols of an encoded field.</summary>
    /// <param name="encoded">An encoded array or symbol. An empty span and null have no symbols.</param>
    public AmqpSymbolReader(ReadOnlySpan<byte> encoded)
    {
        if (encoded.IsEmpty)
        {
            return;
        }

        var reader = new AmqpReader(encoded);
        switch (reader.PeekType())
        {
            case AmqpType.Null:
                reader.TryReadNull();
                break;
            case AmqpType.Array:
                _symbols = reader.ReadArray(out _);
                break;
            default:
                _symbols = reader;
                reader.Skip();
                break;
        }

        reader.EnsureEnd();
    }

    /// <summary>The current symbol as ASCII.</summary>
    public ReadOnlySpan<byte> Current { get; private set; }

    /// <summary>Moves to the next symbol. Returns false at the end.</summary>
    public bool MoveNext()
    {
        if (_symbols.AtEnd)
        {
            return false;
        }

        Current = _symbols.ReadSymbol();
        return true;
    }

    /// <summary>Returns the reader itself, for <c>foreach</c>.</summary>
    public readonly AmqpSymbolReader GetEnumerator() => this;
}
