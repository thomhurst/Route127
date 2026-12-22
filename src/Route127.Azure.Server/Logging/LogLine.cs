using System.Globalization;
using System.Text;
using Microsoft.Extensions.Logging;

namespace Route127.Azure.Server.Logging;

/// <summary>
/// Formats an event as one line: UTC time, level, category, message, named values and exception. Text in an event can
/// come from a client, so no character of it can end the line or control a terminal.
/// </summary>
internal static class LogLine
{
    /// <summary>
    /// The most characters in a line, without its line break. It bounds what the queue holds for one event. The message,
    /// each value and the exception are still formatted in full first, because <see cref="ILogger"/> only offers whole
    /// strings. Those strings are temporary.
    /// </summary>
    public const int MaxLength = 16 * 1024;

    private const string CutMarker = "...(cut)";

    // Message templates add their own text to the values under this name.
    private const string TemplateName = "{OriginalFormat}";

    /// <summary>Appends the line and its line break to an empty <paramref name="line"/>.</summary>
    public static void Append<TState>(
        StringBuilder line,
        DateTimeOffset time,
        LogLevel level,
        string category,
        TState state,
        Exception? exception,
        Func<TState, Exception?, string> formatter)
    {
        line.Append(CultureInfo.InvariantCulture, $"{time.UtcDateTime:yyyy-MM-dd'T'HH:mm:ss.fff'Z'} {level} ");
        AppendEscaped(line, category, quoted: false);
        line.Append(": ");
        AppendEscaped(line, formatter(state, exception), quoted: false);

        if (state is IReadOnlyList<KeyValuePair<string, object?>> values)
        {
            for (var i = 0; i < values.Count && line.Length <= MaxLength; i++)
            {
                var (name, value) = values[i];

                if (name != TemplateName)
                {
                    // Convert.ToString returns an empty string for null.
                    AppendValue(line, name, value is null ? null : Convert.ToString(value, CultureInfo.InvariantCulture));
                }
            }
        }

        if (exception is not null)
        {
            AppendValue(line, "Exception", exception.ToString());
        }

        if (line.Length > MaxLength)
        {
            var length = MaxLength - CutMarker.Length;
            // Keeps both halves of a surrogate pair or neither.
            line.Length = char.IsHighSurrogate(line[length - 1]) ? length - 1 : length;
            line.Append(CutMarker);
        }

        line.Append('\n');
    }

    /// <summary>Appends <c> name=value</c>, with quotes when the end of the value would otherwise be unclear.</summary>
    private static void AppendValue(StringBuilder line, string name, string? value)
    {
        line.Append(' ');
        AppendEscaped(line, name, quoted: false);
        line.Append('=');

        if (value is null)
        {
            line.Append("null");
        }
        else if (value.Length == 0 || value == "null" || value.AsSpan().ContainsAny(" =\"\\"))
        {
            line.Append('"');
            AppendEscaped(line, value, quoted: true);
            line.Append('"');
        }
        else
        {
            AppendEscaped(line, value, quoted: false);
        }
    }

    private static void AppendEscaped(StringBuilder line, string text, bool quoted)
    {
        // Every character takes at least one place in the line, so the rest of a longer text would be cut anyway.
        var remaining = text.AsSpan(0, Math.Min(text.Length, MaxLength + 1));

        if (!quoted && !remaining.ContainsAnyExceptInRange(' ', '~'))
        {
            line.Append(remaining);
            return;
        }

        foreach (var rune in remaining.EnumerateRunes())
        {
            switch (rune.Value)
            {
                case '\n':
                    line.Append("\\n");
                    break;
                case '\r':
                    line.Append("\\r");
                    break;
                case '\t':
                    line.Append("\\t");
                    break;
                case '"' or '\\' when quoted:
                    line.Append('\\').Append((char)rune.Value);
                    break;
                default:
                    AppendRune(line, rune);
                    break;
            }
        }
    }

    private static void AppendRune(StringBuilder line, Rune rune)
    {
        Span<char> units = stackalloc char[2];
        units = units[..rune.EncodeToUtf16(units)];

        // Format characters include those that change the direction of text, which can make a line look like another one.
        if (Rune.GetUnicodeCategory(rune) is not (UnicodeCategory.Control or UnicodeCategory.Format
            or UnicodeCategory.LineSeparator or UnicodeCategory.ParagraphSeparator))
        {
            line.Append(units);
            return;
        }

        foreach (var unit in units)
        {
            line.Append(CultureInfo.InvariantCulture, $"\\u{(int)unit:X4}");
        }
    }
}
