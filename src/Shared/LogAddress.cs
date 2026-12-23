namespace Route127.Logging;

/// <summary>
/// The address of a link or the audience of a token in a log event. Leaves out the user information and the query of a URI, because a
/// client could put a password or a signature there, and treats the rest like <see cref="LogText"/>.
/// </summary>
/// <remarks>Like <see cref="LogText"/>, this file is compiled into every library that needs it.</remarks>
internal readonly struct LogAddress(string? address)
{
    /// <summary>What to log instead of a text that repeats an address with a query.</summary>
    public const string HiddenText = "(not logged, because the address has a query)";

    private const string SchemeEnd = "://";

    public static implicit operator LogAddress(string? address) => new(address);

    /// <summary>
    /// Whether the address has a query. A text that repeats the address then contains the query too. No entity has a question mark in
    /// its name, so an encoded one also counts.
    /// </summary>
    public bool HasQuery => address is not null && FindQuery(address) < address.Length;

    public override string ToString()
    {
        if (address is null)
        {
            return new LogText(null).ToString();
        }

        var visible = address.AsSpan(0, FindQuery(address));
        var schemeEnd = visible.IndexOf(SchemeEnd, StringComparison.Ordinal);
        if (schemeEnd >= 0)
        {
            var start = schemeEnd + SchemeEnd.Length;
            var authority = visible[start..];
            if (authority.IndexOfAny('/', '#') is >= 0 and var length)
            {
                authority = authority[..length];
            }

            if (authority.LastIndexOf('@') is >= 0 and var at)
            {
                return new LogText(string.Concat(visible[..start], visible[(start + at + 1)..])).ToString();
            }
        }

        return new LogText(visible.Length == address.Length ? address : visible.ToString()).ToString();
    }

    /// <summary>Returns where the query starts, or the length of the text when it has none.</summary>
    private static int FindQuery(ReadOnlySpan<char> text)
    {
        var plain = text.IndexOf('?');
        var end = plain < 0 ? text.Length : plain;
        var encoded = text[..end].IndexOf("%3F", StringComparison.OrdinalIgnoreCase);

        return encoded < 0 ? end : encoded;
    }
}
