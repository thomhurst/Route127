using System.Buffers.Text;
using System.Text;

namespace Route127.Azure.Protocol.Cbs;

/// <summary>Reads a shared access signature: <c>SharedAccessSignature sr=…&amp;sig=…&amp;se=…&amp;skn=…</c>.</summary>
/// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-sas</remarks>
internal static class SasToken
{
    private static ReadOnlySpan<byte> Scheme => "SharedAccessSignature "u8;

    /// <summary>Reads the expiry time from the field <c>se</c>.</summary>
    /// <param name="token">The token in UTF-8.</param>
    /// <param name="unixSeconds">The expiry time in seconds since the Unix epoch.</param>
    /// <returns>False when this is another kind of token, or the field is missing or not a number.</returns>
    public static bool TryReadExpiry(ReadOnlySpan<byte> token, out long unixSeconds)
    {
        unixSeconds = 0;
        if (token.Length < Scheme.Length || !Ascii.EqualsIgnoreCase(token[..Scheme.Length], Scheme))
        {
            return false;
        }

        var fields = token[Scheme.Length..];
        foreach (var range in fields.Split((byte)'&'))
        {
            var field = fields[range].Trim((byte)' ');
            if (field.StartsWith("se="u8))
            {
                return TryParseSeconds(field["se="u8.Length..], out unixSeconds);
            }
        }

        return false;
    }

    /// <summary>Reads a whole number that fills the text.</summary>
    public static bool TryParseSeconds(ReadOnlySpan<byte> text, out long unixSeconds) =>
        Utf8Parser.TryParse(text, out unixSeconds, out int consumed) && consumed == text.Length;
}
