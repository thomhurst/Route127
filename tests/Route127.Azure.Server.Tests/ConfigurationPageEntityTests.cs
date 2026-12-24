using System.Globalization;
using System.Reflection;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Xml;
using Route127.Azure.Admin;
using Route127.Azure.Broker;
using Route127.Azure.Tests;

namespace Route127.Azure.Server.Tests;

/// <summary>
/// Compares the properties of <c>Config.json</c> in docs/configuration.md, with their defaults and ranges, with what the server
/// accepts and uses. No expected value is written here: each comes from the page or from the server.
/// </summary>
public partial class ConfigurationPageEntityTests
{
    private const string EntityTable = "### Properties of queues, topics and subscriptions";
    private const string ManagementSection = "## Defaults of the management API";

    [Test]
    [Arguments("the file", "@")]
    [Arguments("UserConfig", """{"UserConfig":@}""")]
    [Arguments("Logging", """{"UserConfig":{"Logging":@}}""")]
    [Arguments("a namespace", """{"UserConfig":{"Namespaces":[@]}}""")]
    [Arguments("a queue", """{"UserConfig":{"Namespaces":[{"Queues":[@]}]}}""")]
    [Arguments("a topic", """{"UserConfig":{"Namespaces":[{"Topics":[@]}]}}""")]
    [Arguments("a subscription", """{"UserConfig":{"Namespaces":[{"Topics":[{"Subscriptions":[@]}]}]}}""")]
    [Arguments("a rule", """{"UserConfig":{"Namespaces":[{"Topics":[{"Subscriptions":[{"Rules":[@]}]}]}]}}""")]
    [Arguments("Properties of a queue", """{"UserConfig":{"Namespaces":[{"Queues":[{"Properties":@}]}]}}""")]
    [Arguments("Properties of a topic", """{"UserConfig":{"Namespaces":[{"Topics":[{"Properties":@}]}]}}""")]
    [Arguments("Properties of a subscription", """{"UserConfig":{"Namespaces":[{"Topics":[{"Subscriptions":[{"Properties":@}]}]}]}}""")]
    [Arguments("Properties of a rule", """{"UserConfig":{"Namespaces":[{"Topics":[{"Subscriptions":[{"Rules":[{"Properties":@}]}]}]}]}}""")]
    [Arguments("SqlFilter", """{"UserConfig":{"Namespaces":[{"Topics":[{"Subscriptions":[{"Rules":[{"Properties":{"FilterType":"Sql","SqlFilter":@}}]}]}]}]}}""")]
    [Arguments("CorrelationFilter", """{"UserConfig":{"Namespaces":[{"Topics":[{"Subscriptions":[{"Rules":[{"Properties":{"FilterType":"Correlation","CorrelationFilter":@}}]}]}]}]}}""")]
    [Arguments("Action", """{"UserConfig":{"Namespaces":[{"Topics":[{"Subscriptions":[{"Rules":[{"Properties":{"Action":@}}]}]}]}]}}""")]
    public async Task The_page_has_exactly_the_properties_that_the_server_accepts(string place, string file)
    {
        var documented = GetDocumentedProperties(await ConfigurationPage.ReadAsync(), place).ToHashSet(StringComparer.OrdinalIgnoreCase);

        // The name of every property that the server accepts is somewhere in its source. So offer it every word of the source, and
        // see which ones it does not know. Null is allowed for every type.
        var words = (await ConfigurationPage.ReadSourceAsync())
            .SelectMany(source => WordPattern().Matches(source).Select(match => match.Value))
            .Concat(documented)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);
        var item = $"{{{string.Join(',', words.Select(word => $"\"{word}\":null"))}}}";
        var unknown = ConfigFileReader.Read(file.Replace("@", item, StringComparison.Ordinal)).Warnings
            .Select(warning => warning.Path[(warning.Path.LastIndexOf('.') + 1)..]);
        var accepted = words.Except(unknown, StringComparer.OrdinalIgnoreCase).ToList();

        await Assert.That(ToText(accepted.Except(documented, StringComparer.OrdinalIgnoreCase)))
            .IsEqualTo("").Because($"the page must have every property of {place}");
        await Assert.That(ToText(documented.Except(accepted, StringComparer.OrdinalIgnoreCase)))
            .IsEqualTo("").Because($"the server must accept every property that the page has for {place}");
    }

    [Test]
    public async Task The_types_defaults_and_ranges_of_the_page_are_those_of_the_server()
    {
        var page = await ConfigurationPage.ReadAsync();
        await using var server = await StartAsync();
        List<string> onPage = [];
        List<string> inServer = [];

        foreach (var row in ConfigurationPage.ReadTable(page, EntityTable))
        {
            var name = ConfigurationPage.FindCode(row[0]).Single();
            foreach (var entity in GetConfiguredEntities(server).Where(entity => IsFor(row[1], entity)))
            {
                var property = GetProperty(entity, name);
                var range = GetRange(entity, property);
                onPage.Add($"{entity.Name} {name}: {row[2]}, {row[3]}, {GetDocumentedRange(row[4])}");
                inServer.Add($"{entity.Name} {name}: {DescribeType(property)}, {DescribeInFile(property.GetValue(entity))}, {DescribeRange(range)}");
            }
        }

        await Assert.That(onPage).IsNotEmpty();
        await Assert.That(string.Join('\n', onPage)).IsEqualTo(string.Join('\n', inServer));
    }

    [Test]
    public async Task The_defaults_of_the_management_API_on_the_page_are_those_of_the_server()
    {
        const string Shortest = "Shortest ";
        var page = await ConfigurationPage.ReadAsync();
        await using var server = await StartAsync();
        var pairs = GetConfiguredEntities(server).Zip(CreateManagedEntities(server)).ToList();
        List<string> onPage = [];
        List<string> inServer = [];
        HashSet<string> compared = new(StringComparer.Ordinal);

        foreach (var row in ConfigurationPage.ReadTable(page, ManagementSection))
        {
            var isShortest = row[0].StartsWith(Shortest, StringComparison.Ordinal);
            foreach (var name in ConfigurationPage.FindCode(row[0]))
            {
                if (!isShortest)
                {
                    compared.Add(name);
                }

                Compare(name, row[1].Trim('`'), row[2].Trim('`'), (entity, property) =>
                    isShortest ? GetRange(entity, property)?.Minimum : property.GetValue(entity));
            }
        }

        // The settings that Config.json does not have.
        var others = page[page.IndexOf(ManagementSection, StringComparison.Ordinal)..].Split('\n')
            .Single(line => line.StartsWith("`Config.json` has no property for the other settings", StringComparison.Ordinal));
        var settings = OtherSettingPattern().Matches(others);
        foreach (Match setting in settings)
        {
            var value = setting.Groups["value"] is { Success: true } number
                ? number.Value.Replace(",", "", StringComparison.Ordinal)
                : DescribeForPeople(TimeSpan.MaxValue);
            Compare(setting.Groups["name"].Value, value, value, (entity, property) => property.GetValue(entity));
        }

        // Every setting that the paragraph names was compared.
        await Assert.That(settings.Count).IsEqualTo(ConfigurationPage.FindCode(others).Count() - 1);
        await Assert.That(string.Join('\n', onPage)).IsEqualTo(string.Join('\n', inServer));

        // The table cannot leave out a property that has a default in Config.json.
        var withDefault = pairs.SelectMany(pair => ConfigurationPage.ReadTable(page, EntityTable)
            .Where(row => IsFor(row[1], pair.First))
            .Select(row => GetProperty(pair.First, ConfigurationPage.FindCode(row[0]).Single()))
            .Where(property => property.GetValue(pair.First) is not null || property.GetValue(pair.Second) is not null)
            .Select(property => property.Name));
        await Assert.That(ToText(compared)).IsEqualTo(ToText(withDefault));

        void Compare(string name, string inFile, string throughApi, Func<EntityDescription, PropertyInfo, object?> get)
        {
            var found = pairs.Where(pair => pair.First.GetType().GetProperty(name) is not null).ToList();
            if (found.Count == 0)
            {
                throw new InvalidOperationException($"No entity has the property {name}.");
            }

            foreach (var (configured, managed) in found)
            {
                var property = GetProperty(configured, name);
                onPage.Add($"{configured.Name} {name}: {inFile}, {throughApi}");
                inServer.Add($"{configured.Name} {name}: {DescribeForPeople(get(configured, property))}, {DescribeForPeople(get(managed, property))}");
            }
        }
    }

    private static IEnumerable<string> GetDocumentedProperties(string page, string place)
    {
        const string Structure = "### Structure";
        const string Namespace = "The namespace has these properties:";
        const string Rule = "A rule has a `Name` and `Properties`:";
        const string RuleTable = "A subscription without rules gets the rule";
        const string Preprocessing = "`RequiresPreprocessing` is accepted in the `Properties` of a rule, in both filters and in the action";

        return place switch
        {
            "the file" => GetNames(Structure, ""),
            "UserConfig" => GetNames(Structure, "UserConfig."),
            "Logging" => GetNames(Structure, "UserConfig.Logging."),
            "a namespace" => GetNames(Namespace, ""),
            "a queue" => GetNamesInMeaning("Queues"),
            "a topic" => GetNamesInMeaning("Topics"),
            "a subscription" => ConfigurationPage.FindCode(ConfigurationPage.ReadLine(page, "A subscription has a ")),
            "a rule" => page.Contains(Rule, StringComparison.Ordinal) ? ConfigurationPage.FindCode(Rule) : throw Missing(Rule),
            "Properties of a queue" => GetEntityNames(new QueueDescription("queue")),
            "Properties of a topic" => GetEntityNames(new TopicDescription("topic")),
            "Properties of a subscription" => GetEntityNames(new SubscriptionDescription("topic", "subscription")),
            "Properties of a rule" => GetNames(RuleTable, "").Append(GetIgnored()),
            "SqlFilter" => GetNames(RuleTable, "SqlFilter.").Append(GetIgnored()),
            "Action" => GetNames(RuleTable, "Action.").Append(GetIgnored()),
            "CorrelationFilter" => GetNames("The conditions of a `CorrelationFilter`:", "").Append(GetIgnored()),
            _ => throw new ArgumentOutOfRangeException(nameof(place), place, null),
        };

        // Returns the part after the prefix, up to the next dot.
        IEnumerable<string> GetNames(string line, string prefix) => ConfigurationPage.ReadTable(page, line)
            .Select(row => ConfigurationPage.FindCode(row[0]).Single())
            .Where(name => name.StartsWith(prefix, StringComparison.Ordinal))
            .Select(name => name[prefix.Length..].Split('.')[0]);

        IEnumerable<string> GetNamesInMeaning(string name) => ConfigurationPage.FindCode(
            ConfigurationPage.ReadTable(page, Namespace).Single(row => row[0] == $"`{name}`")[3]);

        IEnumerable<string> GetEntityNames(EntityDescription entity) => ConfigurationPage.ReadTable(page, EntityTable)
            .Where(row => IsFor(row[1], entity))
            .Select(row => ConfigurationPage.FindCode(row[0]).Single());

        // The page describes this one in a sentence, because it has no effect anywhere.
        string GetIgnored() => page.Contains(Preprocessing, StringComparison.Ordinal)
            ? ConfigurationPage.FindCode(Preprocessing).First()
            : throw Missing(Preprocessing);

        static InvalidOperationException Missing(string text) => new($"The page does not have this text: {text}");
    }

    /// <summary>Starts a server with one entity of each type that sets nothing but its name.</summary>
    private static Task<EmulatorServer> StartAsync() => TestServer.StartAsync(new EmulatorServerOptions
    {
        ConfigJson = """
            {"UserConfig":{"Namespaces":[{
              "Name":"ns","Queues":[{"Name":"queue"}],"Topics":[{"Name":"topic","Subscriptions":[{"Name":"subscription"}]}]
            }]}}
            """,
    });

    private static EntityDescription[] GetConfiguredEntities(EmulatorServer server)
    {
        var entities = server.Broker.Namespace;

        return [entities.GetQueue("queue")!, entities.GetTopic("topic")!, entities.GetSubscription("topic", "subscription")!];
    }

    /// <summary>Creates the same entities as the management API does for a request that sets nothing. The order is the same.</summary>
    private static EntityDescription[] CreateManagedEntities(EmulatorServer server)
    {
        var entities = server.Broker.Namespace;

        return
        [
            entities.CreateQueue(new QueueDescription("managed-queue")).Value!,
            entities.CreateTopic(new TopicDescription("managed-topic")).Value!,
            entities.CreateSubscription(new SubscriptionDescription("managed-topic", "managed-subscription"), null).Value!,
        ];
    }

    private static bool IsFor(string cell, EntityDescription entity)
    {
        if (cell == "All")
        {
            return true;
        }

        var kinds = cell.Split(", ").Select(kind => kind.ToUpperInvariant() switch
        {
            "QUEUES" => typeof(QueueDescription),
            "TOPICS" => typeof(TopicDescription),
            "SUBSCRIPTIONS" => typeof(SubscriptionDescription),
            _ => throw new InvalidOperationException($"'{cell}' does not say which entities have the property."),
        });

        return kinds.Contains(entity.GetType());
    }

    private static PropertyInfo GetProperty(EntityDescription entity, string name) =>
        entity.GetType().GetProperty(name) ?? throw new InvalidOperationException($"{entity.GetType().Name} has no property {name}.");

    /// <summary>Returns the range that the validation gives for a value outside it, or null when it accepts every value.</summary>
    private static EntityValueRange? GetRange(EntityDescription entity, PropertyInfo property)
    {
        object[] extremes = GetValueType(property) switch
        {
            var type when type == typeof(TimeSpan) => [TimeSpan.MinValue, TimeSpan.MaxValue],
            var type when type == typeof(int) => [int.MinValue, int.MaxValue],
            _ => [],
        };

        foreach (var value in extremes)
        {
            var changed = entity with { };
            property.SetValue(changed, value);
            var errors = changed switch
            {
                QueueDescription queue => EntityValidation.Validate(queue),
                TopicDescription topic => EntityValidation.Validate(topic),
                SubscriptionDescription subscription => EntityValidation.Validate(subscription),
                _ => throw new InvalidOperationException($"{changed.GetType().Name} has no validation."),
            };
            if (errors.Where(error => error.Property == property.Name).Select(error => error.Range).FirstOrDefault() is { } range)
            {
                return range;
            }
        }

        return null;
    }

    private static Type GetValueType(PropertyInfo property) =>
        Nullable.GetUnderlyingType(property.PropertyType) ?? property.PropertyType;

    private static string DescribeType(PropertyInfo property) => GetValueType(property) switch
    {
        var type when type == typeof(TimeSpan) => "Duration",
        var type when type == typeof(int) => "Whole number",
        var type when type == typeof(bool) => "Boolean",
        var type when type == typeof(string) => "String",
        var type => throw new InvalidOperationException($"The page has no name for {type}."),
    };

    /// <summary>Returns a value as the page shows one that belongs in the file.</summary>
    private static string DescribeInFile(object? value) => value is null ? "None" : $"`{ToJson(value)}`";

    private static string ToJson(object value) => value is TimeSpan duration
        ? XmlConvert.ToString(duration)
        : JsonSerializer.Serialize(value);

    private static string DescribeRange(EntityValueRange? range)
    {
        return range switch
        {
            null => "no range",
            { Maximum: TimeSpan maximum } when maximum == TimeSpan.MaxValue => $"From {Describe(range.Minimum)}",
            _ => $"{Describe(range.Minimum)} to {Describe(range.Maximum)}",
        };

        static string Describe(object value) => value is TimeSpan ? $"`{ToJson(value)}`" : ToJson(value);
    }

    /// <summary>Returns the range at the start of a cell, which can have more text after it.</summary>
    private static string GetDocumentedRange(string cell) =>
        RangePattern().Match(cell) is { Success: true } match ? match.Value : "no range";

    /// <summary>Returns a value as the page shows it in a sentence or a comparison.</summary>
    private static string DescribeForPeople(object? value)
    {
        switch (value)
        {
            case null:
                return "None";
            case TimeSpan duration when duration == TimeSpan.MaxValue:
                return "No limit";
            case TimeSpan duration:
                var (count, unit) = duration switch
                {
                    { Ticks: var ticks } when ticks % TimeSpan.TicksPerDay == 0 => (ticks / TimeSpan.TicksPerDay, "day"),
                    { Ticks: var ticks } when ticks % TimeSpan.TicksPerHour == 0 => (ticks / TimeSpan.TicksPerHour, "hour"),
                    { Ticks: var ticks } when ticks % TimeSpan.TicksPerMinute == 0 => (ticks / TimeSpan.TicksPerMinute, "minute"),
                    { Ticks: var ticks } => (ticks / TimeSpan.TicksPerSecond, "second"),
                };

                return string.Create(CultureInfo.InvariantCulture, $"{count} {unit}{(count == 1 ? "" : "s")}");
            default:
                return ToJson(value);
        }
    }

    private static string ToText(IEnumerable<string> names) => string.Join('\n', names.Distinct().Order(StringComparer.Ordinal));

    [GeneratedRegex("[A-Za-z_][A-Za-z0-9_]*")]
    private static partial Regex WordPattern();

    // For example "From `PT1S`", "`PT5S` to `PT5M`" or "1 to 10".
    [GeneratedRegex(@"^(From )?(`P[^`]+`|\d+)( to (`P[^`]+`|\d+))?")]
    private static partial Regex RangePattern();

    // For example "a `MaxSizeInMegabytes` of 1,024" or "no `AutoDeleteOnIdle`".
    [GeneratedRegex(@"`(?<name>\w+)` of (?<value>\d[\d,]*\d|\d)|no `(?<name>\w+)`")]
    private static partial Regex OtherSettingPattern();
}
