namespace Route127.Azure.Admin.Tests;

/// <summary>Writes parts of a <c>Config.json</c> for tests, and reads them.</summary>
internal static class Config
{
    public const string Namespace = "$.UserConfig.Namespaces[0]";

    /// <summary>A valid correlation rule.</summary>
    public const string Rule = """{"Name":"r","Properties":{"FilterType":"Correlation","CorrelationFilter":{"Label":"red"}}}""";

    /// <summary>Returns a file with one namespace.</summary>
    public static string File(string queues = "", string topics = "") =>
        $$$$"""{"UserConfig":{"Namespaces":[{"Name":"ns","Queues":[{{{{queues}}}}],"Topics":[{{{{topics}}}}]}],"Logging":{"Type":"Console"}}}""";

    /// <summary>Returns a queue.</summary>
    public static string Queue(string name, string properties = "") => $$$"""{"Name":"{{{name}}}","Properties":{{{{properties}}}}}""";

    /// <summary>Returns a topic.</summary>
    public static string Topic(string name, string subscriptions = "", string properties = "") =>
        $$$"""{"Name":"{{{name}}}","Properties":{{{{properties}}}},"Subscriptions":[{{{subscriptions}}}]}""";

    /// <summary>Returns a subscription.</summary>
    public static string Subscription(string name, string properties = "", string rules = "") =>
        $$$"""{"Name":"{{{name}}}","Properties":{{{{properties}}}},"Rules":[{{{rules}}}]}""";

    /// <summary>Returns a file with a topic, a subscription and one rule that has these properties.</summary>
    public static string FileWithRule(string properties) =>
        File(topics: Topic("t", Subscription("s", rules: $$$"""{"Name":"r","Properties":{{{{properties}}}}}""")));

    /// <summary>Reads a file that has to be valid.</summary>
    public static async Task<ConfigFile> ReadValid(string json, bool expectWarnings = false)
    {
        var result = ConfigFileReader.Read(json);

        await Assert.That(result.Errors).IsEmpty();
        if (!expectWarnings)
        {
            await Assert.That(result.Warnings).IsEmpty();
        }

        return result.File!;
    }

    /// <summary>Reads a file that must have exactly one error, which has this path and contains these texts.</summary>
    public static async Task ExpectError(string json, string path, params string[] texts)
    {
        var result = ConfigFileReader.Read(json);

        await Assert.That(result.Errors.Select(error => error.Path)).IsEquivalentTo([path], StringComparer.Ordinal);
        foreach (var text in texts)
        {
            await Assert.That(result.Errors[0].Message).Contains(text);
        }
    }
}
