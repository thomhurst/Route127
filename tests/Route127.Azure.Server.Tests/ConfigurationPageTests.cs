using System.Text.RegularExpressions;

namespace Route127.Azure.Server.Tests;

/// <summary>Compares docs/configuration.md with the source of the server.</summary>
public partial class ConfigurationPageTests
{
    [Test]
    public async Task The_tables_have_exactly_the_environment_variables_of_the_source()
    {
        var assembly = typeof(ConfigurationPageTests).Assembly;
        var inSource = new SortedSet<string>(StringComparer.Ordinal);
        foreach (var name in assembly.GetManifestResourceNames().Where(name => name.StartsWith("Source/", StringComparison.Ordinal)))
        {
            inSource.UnionWith(FindVariables(await ReadAsync(name)));
        }

        var page = await ReadAsync("configuration.md");
        var inTables = page.Split('\n')
            .Where(line => line.StartsWith("| `", StringComparison.Ordinal))
            .SelectMany(line => FindVariables(line.Split('|')[1]));

        // Fails when the source is not embedded, instead of comparing nothing.
        await Assert.That(inSource).Contains(TlsSettings.PortVariable);
        await Assert.That(ToText(inTables)).IsEqualTo(ToText(inSource));

        // The text around the tables cannot name a variable that does not exist either.
        await Assert.That(ToText(FindVariables(page))).IsEqualTo(ToText(inSource));

        async Task<string> ReadAsync(string resource)
        {
            using var reader = new StreamReader(assembly.GetManifestResourceStream(resource)!);
            return await reader.ReadToEndAsync();
        }
    }

    private static IEnumerable<string> FindVariables(string text) => VariablePattern().Matches(text).Select(match => match.Value);

    private static string ToText(IEnumerable<string> variables) => string.Join('\n', variables.Distinct().Order(StringComparer.Ordinal));

    // EMULATOR_HTTP_PORT is the only variable of Microsoft's emulator that the server reads.
    [GeneratedRegex("(ROUTE127|EMULATOR)_[A-Z0-9_]*[A-Z0-9]")]
    private static partial Regex VariablePattern();
}
