using System.Globalization;
using System.Text;
using System.Text.Json;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>Reads the <c>Config.json</c> of Microsoft's Service Bus emulator.</summary>
/// <remarks>
/// A pure function, so any thread can call it. The format is that of
/// https://github.com/Azure/azure-service-bus-emulator-installer/blob/c2791685c540ac74a06416fa1280db2872f6ba17/ServiceBus-Emulator/Schema/Config-schema.json
/// but it accepts more than the schema, because real files differ from it. It does not check whether a value is in range.
/// </remarks>
public static class ConfigFileReader
{
    private const string Structure =
        """{"UserConfig":{"Namespaces":[{"Name":"sbemulatorns","Queues":[],"Topics":[]}],"Logging":{"Type":"Console"}}}""";

    /// <summary>Reads the text of a file and returns its content with every error and warning.</summary>
    /// <param name="json">The text, with or without a byte order mark.</param>
    /// <param name="tier">
    /// The tier of the namespace. Only in Premium, the file can have <c>MaxMessageSizeInKilobytes</c>, which the format does not have.
    /// </param>
    public static ConfigFileResult Read(string json, NamespaceTier tier = NamespaceTier.Standard)
    {
        ArgumentNullException.ThrowIfNull(json);

        // Half of a surrogate pair becomes a replacement character here, so the parser only sees valid UTF-8.
        var utf8 = Encoding.UTF8.GetBytes(json is ['\uFEFF', .. var rest] ? rest : json);
        JsonDocument document;
        try
        {
            document = JsonDocument.Parse(
                utf8, new JsonDocumentOptions { CommentHandling = JsonCommentHandling.Skip, AllowTrailingCommas = true });
        }
        catch (JsonException exception)
        {
            return new ConfigFileResult(null, [new ConfigFileProblem("$", DescribeInvalidJson(utf8, exception))], []);
        }

        using (document)
        {
            var problems = new ConfigProblems();
            var file = ReadRoot(document.RootElement, problems, tier);
            problems.WarnAboutUnknownProperties();

            return new ConfigFileResult(file, problems.Errors, problems.Warnings);
        }
    }

    private static ConfigFile? ReadRoot(JsonElement root, ConfigProblems problems, NamespaceTier tier)
    {
        if (root.ValueKind != JsonValueKind.Object)
        {
            problems.AddError("$", $"The file must have this structure: {Structure}");

            return null;
        }

        var file = new ConfigObject(root, "$", problems);
        if (file.Take("UserConfig") is not { ValueKind: JsonValueKind.Object } value)
        {
            problems.AddError("$.UserConfig", $"The file must have this structure: {Structure}");

            return null;
        }

        return new ConfigFileMapper(problems, tier).Map(new ConfigObject(value, "$.UserConfig", problems));
    }

    private static string DescribeInvalidJson(byte[] utf8, JsonException exception)
    {
        var line = (int)(exception.LineNumber ?? 0);
        var start = 0;
        for (var i = 0; i < line; i++)
        {
            start += utf8.AsSpan(start).IndexOf((byte)'\n') + 1;
        }

        // The exception counts bytes, but an editor shows characters.
        var length = (int)Math.Clamp(exception.BytePositionInLine ?? 0, 0, utf8.Length - start);
        var position = Encoding.UTF8.GetCharCount(utf8, start, length);

        // The parser appends its own position, which counts lines from 0.
        var reason = exception.Message;
        var suffix = reason.IndexOf(" LineNumber:", StringComparison.Ordinal);

        return string.Create(
            CultureInfo.InvariantCulture,
            $"Invalid JSON at line {line + 1}, position {position + 1}. {(suffix < 0 ? reason : reason[..suffix])}");
    }
}
