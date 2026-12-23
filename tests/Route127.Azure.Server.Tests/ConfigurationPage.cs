using System.Text.RegularExpressions;

namespace Route127.Azure.Server.Tests;

/// <summary>Reads docs/configuration.md, and the source that it describes.</summary>
internal static partial class ConfigurationPage
{
    /// <summary>Returns the page, with <c>\n</c> as the line break.</summary>
    public static async Task<string> ReadAsync() => (await ReadResourceAsync("configuration.md")).ReplaceLineEndings("\n");

    /// <summary>Returns the text of each source file of the server.</summary>
    public static async Task<IReadOnlyList<string>> ReadSourceAsync()
    {
        List<string> files = [];
        foreach (var name in typeof(ConfigurationPage).Assembly.GetManifestResourceNames())
        {
            if (name.StartsWith("Source/", StringComparison.Ordinal))
            {
                files.Add(await ReadResourceAsync(name));
            }
        }

        return files;
    }

    /// <summary>Returns the cells of the first table after a line, without its header.</summary>
    /// <param name="page">The page.</param>
    /// <param name="line">The start of a line above the table. The first line that starts with it counts.</param>
    public static IReadOnlyList<string[]> ReadTable(string page, string line) =>
    [
        .. page.Split('\n')
            .SkipWhile(text => !text.StartsWith(line, StringComparison.Ordinal))
            .SkipWhile(text => !text.StartsWith('|'))
            .TakeWhile(text => text.StartsWith('|'))
            .Skip(2)
            .Select(text => text.Split('|')[1..^1].Select(cell => cell.Trim()).ToArray()),
    ];

    /// <summary>Returns the only line that starts with a text.</summary>
    public static string ReadLine(string page, string start) =>
        page.Split('\n').Single(line => line.StartsWith(start, StringComparison.Ordinal));

    /// <summary>Returns what is formatted as code in a text.</summary>
    public static IEnumerable<string> FindCode(string text) => CodePattern().Matches(text).Select(match => match.Groups[1].Value);

    private static async Task<string> ReadResourceAsync(string name)
    {
        using var reader = new StreamReader(typeof(ConfigurationPage).Assembly.GetManifestResourceStream(name)!);

        return await reader.ReadToEndAsync();
    }

    [GeneratedRegex("`([^`]+)`")]
    private static partial Regex CodePattern();
}
