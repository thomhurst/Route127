using System.Globalization;
using System.Text;

namespace Route127.Logging;

/// <summary>
/// Text from a client in a log event, such as the name of an entity. Escapes the characters that could forge a line or control a
/// terminal, and cuts the text at <see cref="MaxLength"/> characters.
/// </summary>
/// <remarks>
/// The work is done in <see cref="ToString"/>, so an event that is not logged costs nothing. This file is compiled into every
/// library that logs such text, because they have no common project.
/// </remarks>
internal readonly struct LogText(string? text)
{
    /// <summary>The most characters of the result, with the escapes.</summary>
    public const int MaxLength = 256;

    public static implicit operator LogText(string? text) => new(text);

    public override string ToString()
    {
        if (text is null)
        {
            return "(null)";
        }

        return text.Length <= MaxLength && !text.AsSpan().ContainsAnyExceptInRange(' ', '~') ? text : Escape(text);
    }

    private static string Escape(string text)
    {
        var result = new StringBuilder(Math.Min(text.Length, MaxLength));
        Span<char> units = stackalloc char[2];
        foreach (var rune in text.EnumerateRunes())
        {
            // Half of a surrogate pair arrives here as U+FFFD.
            var characters = units[..rune.EncodeToUtf16(units)];
            var isEscaped = Rune.GetUnicodeCategory(rune) is UnicodeCategory.Control or UnicodeCategory.Format
                or UnicodeCategory.LineSeparator or UnicodeCategory.ParagraphSeparator;

            // An escape or a pair that does not fit is left out as a whole.
            if (result.Length + (isEscaped ? 6 * characters.Length : characters.Length) > MaxLength)
            {
                break;
            }

            if (!isEscaped)
            {
                result.Append(characters);
                continue;
            }

            foreach (var unit in characters)
            {
                result.Append(CultureInfo.InvariantCulture, $"\\u{(int)unit:X4}");
            }
        }

        return result.ToString();
    }
}
