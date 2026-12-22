using System.Text;

namespace Route127.Azure.Protocol;

/// <summary>Makes text from a client safe to repeat in a log or an error.</summary>
/// <remarks>Line breaks could forge lines in a log, and stop the patterns with which SDKs search an error.</remarks>
internal static class ClientText
{
    // The longest entity path in Service Bus.
    private const int MaxNameLength = 260;

    // Our own limit. A detail can quote a SQL filter, which has at most 1,024 characters.
    private const int MaxDetailLength = 2048;

    /// <summary>Removes control characters and line breaks from a name, and cuts it to 260 characters.</summary>
    public static string CleanName(ReadOnlySpan<char> name) => Clean(name, MaxNameLength, replaceBreaks: false);

    /// <summary>Puts the detail of a broker error on one line, and cuts it to 2,048 characters.</summary>
    /// <remarks>The broker's texts have line breaks between sentences, so a space takes their place.</remarks>
    public static string CleanDetail(ReadOnlySpan<char> detail) => Clean(detail, MaxDetailLength, replaceBreaks: true).Trim();

    private static string Clean(ReadOnlySpan<char> text, int maxLength, bool replaceBreaks)
    {
        var result = new StringBuilder(Math.Min(text.Length, maxLength));
        var isAfterBreak = false;
        foreach (var character in text)
        {
            // U+2028 and U+2029 are line breaks but not control characters. The patterns of Java and JavaScript stop there.
            if (char.IsControl(character) || character is '\u2028' or '\u2029')
            {
                isAfterBreak = replaceBreaks;
                continue;
            }

            if (isAfterBreak && result.Length < maxLength)
            {
                result.Append(' ');
            }

            isAfterBreak = false;
            if (result.Length == maxLength)
            {
                // Do not leave half of a surrogate pair.
                if (char.IsLowSurrogate(character) && char.IsHighSurrogate(result[^1]))
                {
                    result.Length--;
                }

                break;
            }

            result.Append(character);
        }

        return result.ToString();
    }
}
