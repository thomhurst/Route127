using System.Text;

namespace Route127.Azure.Protocol;

/// <summary>Makes text from a client safe to repeat in a log or an error.</summary>
internal static class ClientText
{
    // The longest entity path in Service Bus.
    private const int MaxLength = 260;

    /// <summary>Cuts long text and replaces control characters, which could forge lines in a log.</summary>
    public static string Clean(ReadOnlySpan<char> text)
    {
        var isCut = text.Length > MaxLength;
        var result = new StringBuilder(Math.Min(text.Length, MaxLength) + 1);
        foreach (var character in isCut ? text[..MaxLength] : text)
        {
            result.Append(char.IsControl(character) ? '?' : character);
        }

        return (isCut ? result.Append('…') : result).ToString();
    }
}
