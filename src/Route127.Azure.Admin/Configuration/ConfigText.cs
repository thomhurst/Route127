using System.Text.Encodings.Web;
using System.Text.Json;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>Writes JSON paths and values for people. The results never have a line break, whatever the file contains.</summary>
internal static class ConfigText
{
    private const int MaxLength = 100;

    /// <summary>Returns the path of a property. The name is never shortened, so that two properties never have the same path.</summary>
    public static string Append(string path, string name) =>
        IsSimple(name) ? $"{path}.{name}" : $"{path}['{Escape(name).Replace("'", "\\'", StringComparison.Ordinal)}']";

    /// <summary>Returns a string as JSON, shortened when it is long.</summary>
    public static string Quote(string value) => $"\"{Escape(Shorten(value))}\"";

    /// <summary>Returns a value as JSON, shortened when it is long. Only names the type of an object or array.</summary>
    public static string Describe(JsonElement value) => value.ValueKind switch
    {
        JsonValueKind.Object => "An object",
        JsonValueKind.Array => "An array",
        _ => Shorten(value.GetRawText()),
    };

    /// <summary>
    /// Returns the reason of an error of the broker. Leaves out the lines that it adds for the management API, with the name of
    /// the parameter and its value.
    /// </summary>
    public static string Explain(BrokerError error)
    {
        var detail = error.Detail ?? error.Code.ToString();
        var end = detail.IndexOf("\r\nParameter name: ", StringComparison.Ordinal);

        // A name with a control character is repeated in the reason.
        return string.Concat((end < 0 ? detail : detail[..end]).Trim().Select(c => char.IsControl(c) ? ' ' : c));
    }

    private static string Escape(string value) => JavaScriptEncoder.UnsafeRelaxedJsonEscaping.Encode(value);

    private static string Shorten(string value)
    {
        if (value.Length <= MaxLength)
        {
            return value;
        }

        var length = char.IsHighSurrogate(value[MaxLength - 1]) ? MaxLength - 1 : MaxLength;

        return $"{value.AsSpan(0, length)}...";
    }

    private static bool IsSimple(string name) =>
        name.Length > 0 && !char.IsAsciiDigit(name[0]) && name.All(c => char.IsAsciiLetterOrDigit(c) || c is '_' or '$');
}
