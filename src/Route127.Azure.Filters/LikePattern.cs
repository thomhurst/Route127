namespace Route127.Azure.Filters;

/// <summary>Why a pattern of LIKE is invalid.</summary>
internal enum LikePatternError : byte
{
    None,

    /// <summary>The escape string does not have length 1.</summary>
    Escape,

    /// <summary>The escape character is not followed by a character that needs it.</summary>
    EscapedCharacter,

    /// <summary>The pattern is too long.</summary>
    Length,
}

/// <summary>A compiled pattern of LIKE. Immutable.</summary>
internal sealed class LikePattern
{
    /// <summary>
    /// The most characters in a pattern. A pattern can come from a parameter or a message, so the limit on the expression does not
    /// cover it. Matching takes at most the length of the pattern times that of the text.
    /// </summary>
    public const int MaxLength = 1024;

    // In the elements of a pattern, a literal character is its own code.
    private const int AnyCharacter = -1;
    private const int AnyText = -2;

    private readonly Shape _shape;
    private readonly string _literal;
    private readonly int[] _elements;

    private LikePattern(Shape shape, string literal, int[] elements)
    {
        _shape = shape;
        _literal = literal;
        _elements = elements;
    }

    private enum Shape : byte
    {
        Exact,
        Prefix,
        Suffix,
        Contains,
        General,
    }

    /// <summary>Compiles a pattern, or returns null and the error.</summary>
    public static LikePattern? Create(string pattern, char? escape, out LikePatternError error)
    {
        error = pattern.Length > MaxLength ? LikePatternError.Length : LikePatternError.None;
        if (error != LikePatternError.None)
        {
            return null;
        }

        var elements = new List<int>(pattern.Length);
        for (var i = 0; i < pattern.Length; i++)
        {
            var c = pattern[i];
            if (c == escape)
            {
                i++;
                if (i == pattern.Length || (pattern[i] is not ('%' or '_') && pattern[i] != escape))
                {
                    error = LikePatternError.EscapedCharacter;

                    return null;
                }

                elements.Add(pattern[i]);
            }
            else if (c == '%')
            {
                if (elements.Count == 0 || elements[^1] != AnyText)
                {
                    elements.Add(AnyText);
                }
            }
            else
            {
                elements.Add(c == '_' ? AnyCharacter : c);
            }
        }

        return Create(elements);
    }

    /// <summary>Returns the error as part of a sentence.</summary>
    public static string Describe(LikePatternError error) => error switch
    {
        LikePatternError.Escape => "the escape string must have exactly one character",
        LikePatternError.EscapedCharacter => "the escape character must be followed by '%', '_' or itself",
        _ => "the pattern is longer than 1,024 characters",
    };

    /// <summary>
    /// Whether the whole text matches the pattern. Case matters, which is unconfirmed. This method and
    /// <see cref="IsGeneralMatch"/> are the only places that decide it, and must agree.
    /// </summary>
    public bool IsMatch(string text) => _shape switch
    {
        Shape.Exact => string.Equals(text, _literal, StringComparison.Ordinal),
        Shape.Prefix => text.StartsWith(_literal, StringComparison.Ordinal),
        Shape.Suffix => text.EndsWith(_literal, StringComparison.Ordinal),
        Shape.Contains => text.Contains(_literal, StringComparison.Ordinal),
        _ => IsGeneralMatch(text),
    };

    private static LikePattern Create(List<int> elements)
    {
        var startsWithAny = elements.Count > 0 && elements[0] == AnyText;
        var endsWithAny = elements.Count > 0 && elements[^1] == AnyText;
        var first = startsWithAny ? 1 : 0;
        var literal = elements[first..Math.Max(first, elements.Count - (endsWithAny ? 1 : 0))];
        if (literal.Exists(static element => element < 0))
        {
            return new LikePattern(Shape.General, "", [.. elements]);
        }

        var shape = (startsWithAny, endsWithAny) switch
        {
            (false, false) => Shape.Exact,
            (false, true) => Shape.Prefix,
            (true, false) => Shape.Suffix,
            _ => Shape.Contains,
        };

        return new LikePattern(shape, string.Concat(literal.Select(static element => (char)element)), []);
    }

    /// <summary>
    /// Matches with two positions. After a mismatch it returns only to the last <c>%</c>, which then takes one more character. An
    /// earlier one never needs to change, because the last one can take whatever it would have taken.
    /// </summary>
    private bool IsGeneralMatch(string text)
    {
        var elements = _elements;
        var element = 0;
        var position = 0;
        var lastAny = -1;
        var lastAnyEnd = 0;
        while (position < text.Length)
        {
            if (element < elements.Length && elements[element] == AnyText)
            {
                lastAny = element++;
                lastAnyEnd = position;
            }
            else if (element < elements.Length && (elements[element] == AnyCharacter || elements[element] == text[position]))
            {
                element++;
                position++;
            }
            else if (lastAny >= 0)
            {
                element = lastAny + 1;
                position = ++lastAnyEnd;
            }
            else
            {
                return false;
            }
        }

        while (element < elements.Length && elements[element] == AnyText)
        {
            element++;
        }

        return element == elements.Length;
    }
}
