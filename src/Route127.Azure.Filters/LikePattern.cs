using System.Text;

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

    private readonly Shape _shape;

    /// <summary>The text to find, or the whole pattern for <see cref="Shape.General"/>.</summary>
    private readonly string _text;

    private readonly char? _escape;

    private LikePattern(Shape shape, string text, char? escape)
    {
        _shape = shape;
        _text = text;
        _escape = escape;
    }

    private enum Shape : byte
    {
        Exact,
        Prefix,
        Suffix,
        Contains,
        General,
    }

    /// <summary>Compiles a pattern that is used for many messages, or returns null and the error.</summary>
    public static LikePattern? Create(string pattern, char? escape, out LikePatternError error)
    {
        error = Validate(pattern, escape);
        if (error != LikePatternError.None)
        {
            return null;
        }

        var literal = new StringBuilder(pattern.Length);
        var startsWithAny = false;
        var endsWithAny = false;
        for (var i = 0; i < pattern.Length; i++)
        {
            var isEscaped = pattern[i] == escape;
            if (isEscaped)
            {
                i++;
            }
            else if (pattern[i] == '%')
            {
                startsWithAny |= literal.Length == 0;
                endsWithAny |= literal.Length > 0;
                continue;
            }

            if (endsWithAny || (!isEscaped && pattern[i] == '_'))
            {
                return new LikePattern(Shape.General, pattern, escape);
            }

            literal.Append(pattern[i]);
        }

        var shape = (startsWithAny, endsWithAny) switch
        {
            (false, false) => Shape.Exact,
            (false, true) => Shape.Prefix,
            (true, false) => Shape.Suffix,
            _ => Shape.Contains,
        };

        return new LikePattern(shape, literal.ToString(), null);
    }

    /// <summary>
    /// Matches a pattern that is used once, because it depends on the message. Allocates nothing. The result is meaningless when
    /// there is an error.
    /// </summary>
    public static bool IsMatch(string pattern, char? escape, string text, out LikePatternError error)
    {
        error = Validate(pattern, escape);

        return error == LikePatternError.None && IsGeneralMatch(pattern, escape, text);
    }

    /// <summary>Returns the error of a pattern, whatever the text is.</summary>
    public static LikePatternError Validate(string pattern, char? escape)
    {
        if (pattern.Length > MaxLength)
        {
            return LikePatternError.Length;
        }

        for (var i = 0; i < pattern.Length; i++)
        {
            if (pattern[i] != escape)
            {
                continue;
            }

            i++;
            if (i == pattern.Length || (pattern[i] is not ('%' or '_') && pattern[i] != escape))
            {
                return LikePatternError.EscapedCharacter;
            }
        }

        return LikePatternError.None;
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
        Shape.Exact => string.Equals(text, _text, StringComparison.Ordinal),
        Shape.Prefix => text.StartsWith(_text, StringComparison.Ordinal),
        Shape.Suffix => text.EndsWith(_text, StringComparison.Ordinal),
        Shape.Contains => text.Contains(_text, StringComparison.Ordinal),
        _ => IsGeneralMatch(_text, _escape, text),
    };

    /// <summary>
    /// Matches a valid pattern with two positions. After a mismatch it returns only to the last <c>%</c>, which then takes one more
    /// character. An earlier one never needs to change, because the last one can take whatever it would have taken.
    /// </summary>
    private static bool IsGeneralMatch(string pattern, char? escape, string text)
    {
        var next = 0;
        var position = 0;
        var afterLastAny = -1;
        var lastAnyEnd = 0;
        while (position < text.Length)
        {
            if (next < pattern.Length)
            {
                var isEscaped = pattern[next] == escape;
                if (!isEscaped && pattern[next] == '%')
                {
                    afterLastAny = ++next;
                    lastAnyEnd = position;
                    continue;
                }

                var literal = isEscaped ? next + 1 : next;
                if (pattern[literal] == text[position] || (!isEscaped && pattern[next] == '_'))
                {
                    next = literal + 1;
                    position++;
                    continue;
                }
            }

            if (afterLastAny < 0)
            {
                return false;
            }

            next = afterLastAny;
            position = ++lastAnyEnd;
        }

        // Only wildcards match the empty rest of the text. With '%' as the escape character there are none.
        while (next < pattern.Length && pattern[next] == '%' && escape != '%')
        {
            next++;
        }

        return next == pattern.Length;
    }
}
