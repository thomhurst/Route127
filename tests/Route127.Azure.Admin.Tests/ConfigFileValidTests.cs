using System.Xml;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin.Tests;

/// <summary>
/// Files that must load. The defaults and names come from
/// https://github.com/Azure/azure-service-bus-emulator-installer/blob/c2791685c540ac74a06416fa1280db2872f6ba17/ServiceBus-Emulator/Schema/Config-schema.json
/// </summary>
public class ConfigFileValidTests
{
    private static readonly QueueDescription DefaultQueue = new("q")
    {
        Origin = EntityOrigin.Configuration,
        DefaultMessageTimeToLive = TimeSpan.FromHours(1),
        LockDuration = TimeSpan.FromMinutes(1),
        MaxDeliveryCount = 3,
        RequiresSession = false,
        DeadLetteringOnMessageExpiration = false,
        RequiresDuplicateDetection = false,
        DuplicateDetectionHistoryTimeWindow = TimeSpan.FromSeconds(20),
    };

    private static readonly TopicDescription DefaultTopic = new("t")
    {
        Origin = EntityOrigin.Configuration,
        DefaultMessageTimeToLive = TimeSpan.FromHours(1),
        RequiresDuplicateDetection = false,
        DuplicateDetectionHistoryTimeWindow = TimeSpan.FromSeconds(20),
    };

    private static readonly SubscriptionDescription DefaultSubscription = new("t", "s")
    {
        Origin = EntityOrigin.Configuration,
        DefaultMessageTimeToLive = TimeSpan.FromHours(1),
        LockDuration = TimeSpan.FromMinutes(1),
        MaxDeliveryCount = 3,
        RequiresSession = false,
        DeadLetteringOnMessageExpiration = false,
    };

    [Test]
    public async Task The_file_for_the_interop_scenarios_is_accepted()
    {
        var file = await Config.ReadValid(await ReadResource("Interop.Config.json"));

        await Assert.That(file.Queues).IsNotEmpty();
    }

    [Test]
    public async Task Microsofts_default_file_gives_its_entities()
    {
        var file = await Config.ReadValid(await ReadResource("Microsoft.Config.json"));

        await Assert.That(file.NamespaceName).IsEqualTo("sbemulatorns");
        await Assert.That(file.Logging).IsEqualTo(ConfigFileLogging.File);
        await Assert.That(file.Queues.Select(queue => queue.Description))
            .IsEquivalentTo([DefaultQueue with { Name = "queue.1" }], EqualityComparer<QueueDescription>.Default);
        await Assert.That(file.Topics.Select(topic => topic.Description))
            .IsEquivalentTo([DefaultTopic with { Name = "topic.1" }], EqualityComparer<TopicDescription>.Default);
        for (var i = 0; i < 4; i++)
        {
            await Assert.That(file.Subscriptions[i].Description)
                .IsEqualTo(new SubscriptionDescription("topic.1", $"subscription.{i + 1}")
                {
                    Origin = EntityOrigin.Configuration,
                    DefaultMessageTimeToLive = TimeSpan.FromHours(1),
                    LockDuration = TimeSpan.FromMinutes(1),
                    MaxDeliveryCount = 3,
                    RequiresSession = false,
                    DeadLetteringOnMessageExpiration = false,
                });
        }

        await Assert.That(file.Subscriptions.Count).IsEqualTo(4);
        var rules = file.Subscriptions.Select(subscription => subscription.Rules.Single().Description).ToArray();
        await Assert.That(rules[0]).IsEqualTo(
            new RuleDescription("app-prop-filter-1", new CorrelationFilter { ContentType = "application/json" }));
        await Assert.That(rules[1].Name).IsEqualTo("user-prop-filter-1");
        await Assert.That(((CorrelationFilter)rules[1].Filter).Properties!)
            .IsEquivalentTo(
                [KeyValuePair.Create("prop1", PropertyValue.FromString("value1"))],
                EqualityComparer<KeyValuePair<string, PropertyValue>>.Default);
        await Assert.That(rules[2]).IsEqualTo(new RuleDescription("$Default", new TrueFilter()));
        await Assert.That(rules[3]).IsEqualTo(new RuleDescription(
            "sql-filter-1",
            new SqlFilter("sys.MessageId = '123456' AND userProp1 = 'value1'"),
            new RuleAction("SET sys.To = 'Entity'")));
    }

    [Test]
    [Arguments("")]
    [Arguments(""", "Properties": {}""")]
    [Arguments(""", "Properties": null""")]
    [Arguments(""", "Properties": {"LockDuration": null, "MaxDeliveryCount": null, "RequiresSession": null, "ForwardTo": null}""")]
    [Arguments(""", "Properties": {"ForwardTo": "", "ForwardDeadLetteredMessagesTo": ""}""")]
    public async Task A_missing_value_gets_the_default_of_the_schema(string properties)
    {
        var isTopicToo = !properties.Contains("ForwardTo", StringComparison.Ordinal);
        var file = await Config.ReadValid(Config.File(
            $$"""{"Name": "q"{{properties}}}""",
            $$"""{"Name": "t"{{(isTopicToo ? properties : "")}}, "Subscriptions": [{"Name": "s"{{properties}}}]}"""));

        await Assert.That(file.Queues.Single().Description).IsEqualTo(DefaultQueue);
        await Assert.That(file.Topics.Single().Description).IsEqualTo(DefaultTopic);
        await Assert.That(file.Subscriptions.Single().Description).IsEqualTo(DefaultSubscription);
    }

    [Test]
    public async Task Every_property_is_read()
    {
        const string Receivable = """
            "DefaultMessageTimeToLive": "PT10M", "LockDuration": "PT5M", "MaxDeliveryCount": 7, "RequiresSession": true,
            "DeadLetteringOnMessageExpiration": true, "ForwardTo": "a", "ForwardDeadLetteredMessagesTo": "b"
            """;
        const string Detection = """ "RequiresDuplicateDetection": true, "DuplicateDetectionHistoryTimeWindow": "PT5S" """;
        var file = await Config.ReadValid(Config.File(
            $"{Config.Queue("q", $"{Receivable}, {Detection}")}, {Config.Queue("a")}, {Config.Queue("b")}",
            Config.Topic("t", Config.Subscription("s", Receivable), $""" "DefaultMessageTimeToLive": "PT10M", {Detection}""")));

        await Assert.That(file.Queues.Single(queue => queue.Description.Name == "q").Description).IsEqualTo(DefaultQueue with
        {
            DefaultMessageTimeToLive = TimeSpan.FromMinutes(10),
            LockDuration = TimeSpan.FromMinutes(5),
            MaxDeliveryCount = 7,
            RequiresSession = true,
            DeadLetteringOnMessageExpiration = true,
            ForwardTo = "a",
            ForwardDeadLetteredMessagesTo = "b",
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromSeconds(5),
        });
        await Assert.That(file.Topics.Single().Description).IsEqualTo(DefaultTopic with
        {
            DefaultMessageTimeToLive = TimeSpan.FromMinutes(10),
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromSeconds(5),
        });
        await Assert.That(file.Subscriptions.Single().Description).IsEqualTo(DefaultSubscription with
        {
            DefaultMessageTimeToLive = TimeSpan.FromMinutes(10),
            LockDuration = TimeSpan.FromMinutes(5),
            MaxDeliveryCount = 7,
            RequiresSession = true,
            DeadLetteringOnMessageExpiration = true,
            ForwardTo = "a",
            ForwardDeadLetteredMessagesTo = "b",
        });
    }

    [Test]
    public async Task Comments_trailing_commas_and_a_byte_order_mark_are_accepted()
    {
        var file = await Config.ReadValid("\uFEFF" + """
            // The queues
            {"UserConfig": {"Namespaces": [{"Name": "ns", /* one */ "Queues": [{"Name": "q",},],}],},}
            """);

        await Assert.That(file.Queues.Single().Description).IsEqualTo(DefaultQueue);
    }

    [Test]
    [Arguments("""{"Name": "ns"}""")]
    [Arguments("""{"Name": "ns", "Queues": null, "Topics": null}""")]
    public async Task Missing_and_null_collections_are_empty(string configured)
    {
        var file = await Config.ReadValid($$$$"""{"UserConfig": {"Namespaces": [{{{{configured}}}}], "Logging": null}}""");

        await Assert.That(file.Queues).IsEmpty();
        await Assert.That(file.Topics).IsEmpty();
        await Assert.That(file.Subscriptions).IsEmpty();
        await Assert.That(file.Logging).IsEqualTo(ConfigFileLogging.Console);
    }

    [Test]
    [Arguments("")]
    [Arguments(""", "Subscriptions": null""")]
    [Arguments(""", "Subscriptions": []""")]
    public async Task A_topic_needs_no_subscription(string subscriptions)
    {
        var file = await Config.ReadValid(Config.File(topics: $$"""{"Name": "t"{{subscriptions}}}"""));

        await Assert.That(file.Topics.Single().Description).IsEqualTo(DefaultTopic);
        await Assert.That(file.Subscriptions).IsEmpty();
    }

    [Test]
    [Arguments("")]
    [Arguments(""", "Rules": null""")]
    [Arguments(""", "Rules": []""")]
    public async Task A_subscription_without_rules_gets_the_default_rule(string rules)
    {
        var file = await Config.ReadValid(Config.File(topics: Config.Topic("t", $$"""{"Name": "s"{{rules}}}""")));

        await Assert.That(file.Subscriptions.Single().Rules.Single().Description)
            .IsEqualTo(new RuleDescription("$Default", new TrueFilter()));
    }

    [Test]
    public async Task A_subscription_with_rules_gets_only_those()
    {
        var file = await Config.ReadValid(Config.File(topics: Config.Topic("t", Config.Subscription("s", rules: Config.Rule))));

        await Assert.That(file.Subscriptions.Single().Rules.Single().Description)
            .IsEqualTo(new RuleDescription("r", new CorrelationFilter { Label = "red" }));
    }

    [Test]
    public async Task Property_names_and_filter_types_can_have_another_case()
    {
        var file = await Config.ReadValid("""
            {"userConfig": {"NAMESPACES": [{"name": "ns", "queues": [{"name": "q", "properties": {"lockduration": "PT5S"}}],
              "topics": [{"name": "t", "subscriptions": [{"name": "s", "rules": [
                {"name": "a", "properties": {"filtertype": "SQL", "sqlfilter": {"sqlexpression": "1=1"}}},
                {"name": "b", "properties": {"filterType": "correlation", "correlationFilter": {"label": "x"}}}]}]}]}],
              "logging": {"type": "file, console"}}}
            """);

        await Assert.That(file.Queues.Single().Description.LockDuration).IsEqualTo(TimeSpan.FromSeconds(5));
        await Assert.That(file.Subscriptions.Single().Rules.Select(rule => rule.Description.Filter))
            .IsEquivalentTo(new RuleFilter[] { new SqlFilter("1=1"), new CorrelationFilter { Label = "x" } }, EqualityComparer<RuleFilter>.Default);
        await Assert.That(file.Logging).IsEqualTo(ConfigFileLogging.File | ConfigFileLogging.Console);
    }

    [Test]
    [Arguments("PT0.5S", 5_000_000L)]
    [Arguments("PT1M", TimeSpan.TicksPerMinute)]
    [Arguments("P14D", 14 * TimeSpan.TicksPerDay)]
    [Arguments("P1DT2H3M4.0000005S", TimeSpan.TicksPerDay + (2 * TimeSpan.TicksPerHour) + (3 * TimeSpan.TicksPerMinute) + 40_000_005)]
    [Arguments("P10675199DT2H48M5.4775807S", long.MaxValue)]
    public async Task Durations_with_fractions_and_the_longest_one_are_accepted(string duration, long ticks)
    {
        var file = await Config.ReadValid(Config.File(Config.Queue("q", $""" "DefaultMessageTimeToLive": "{duration}" """)));

        await Assert.That(file.Queues.Single().Description.DefaultMessageTimeToLive).IsEqualTo(TimeSpan.FromTicks(ticks));
    }

    [Test]
    public async Task Ranges_are_not_checked()
    {
        var file = await Config.ReadValid(Config.File(Config.Queue(
            "q", """ "DefaultMessageTimeToLive": "PT0S", "LockDuration": "-PT10M", "MaxDeliveryCount": -100 """)));

        await Assert.That(file.Queues.Single().Description.LockDuration).IsEqualTo(TimeSpan.FromMinutes(-10));
        await Assert.That(file.Queues.Single().Description.MaxDeliveryCount).IsEqualTo(-100);
    }

    [Test]
    public async Task More_than_fifty_entities_are_accepted()
    {
        var file = await Config.ReadValid(Config.File(
            string.Join(',', Enumerable.Range(0, 60).Select(i => Config.Queue($"q{i}"))),
            string.Join(',', Enumerable.Range(0, 60).Select(i => Config.Topic($"t{i}")))));

        await Assert.That(file.Queues.Select(queue => queue.Description.Name).First()).IsEqualTo("q0");
        await Assert.That(file.Queues.Count + file.Topics.Count).IsEqualTo(120);
    }

    [Test]
    public async Task Correlation_conditions_keep_their_types()
    {
        var file = await Config.ReadValid(Config.FileWithRule("""
            "FilterType": "Correlation", "CorrelationFilter": {
              "ContentType": "a", "CorrelationId": "b", "Label": "c", "MessageId": "d", "ReplyTo": "e", "ReplyToSessionId": "f",
              "SessionId": "g", "To": "h", "RequiresPreprocessing": true,
              "Properties": {"text": "10", "yes": true, "no": false, "whole": 10, "min": -9223372036854775808, "double": 1.5,
                "exponent": 1e3, "Text": ""}}
            """));

        var filter = (CorrelationFilter)file.Subscriptions.Single().Rules.Single().Description.Filter;
        await Assert.That(filter with { Properties = null }).IsEqualTo(new CorrelationFilter
        {
            ContentType = "a",
            CorrelationId = "b",
            Label = "c",
            MessageId = "d",
            ReplyTo = "e",
            ReplyToSessionId = "f",
            SessionId = "g",
            To = "h",
        });
        await Assert.That(filter.Properties!).IsEquivalentTo(new Dictionary<string, PropertyValue>
        {
            ["text"] = PropertyValue.FromString("10"),
            ["yes"] = PropertyValue.FromBoolean(true),
            ["no"] = PropertyValue.FromBoolean(false),
            ["whole"] = PropertyValue.FromInt64(10),
            ["min"] = PropertyValue.FromInt64(long.MinValue),
            ["double"] = PropertyValue.FromDouble(1.5),
            ["exponent"] = PropertyValue.FromDouble(1000),
            ["Text"] = PropertyValue.FromString(""),
        }, EqualityComparer<KeyValuePair<string, PropertyValue>>.Default);
    }

    // Aspire writes its resource name as the namespace, a correlation filter for every rule, and durations from XmlConvert:
    // https://github.com/microsoft/aspire/blob/354f9bd456ae0b980c882790c352c063a28ced0c/src/Aspire.Hosting.Azure.ServiceBus/AzureServiceBusRule.cs#L115-L184
    // Its WithConfiguration method lets the user add any other key, and one of its tests adds "Custom".
    [Test]
    [Arguments("{}")]
    [Arguments("""{"Label": "red", "RequiresPreprocessing": true}""")]
    public async Task A_file_from_Aspire_is_accepted(string correlationFilter)
    {
        var lockDuration = TimeSpan.FromSeconds(30.25);
        var result = ConfigFileReader.Read($$$$"""
            {"UserConfig": {"Namespaces": [{"Name": "messaging",
                "Queues": [{"Name": "orders", "Properties": {"DefaultMessageTimeToLive": "{{{{XmlConvert.ToString(TimeSpan.MaxValue)}}}}",
                  "LockDuration": "{{{{XmlConvert.ToString(lockDuration)}}}}"}}],
                "Topics": [{"Name": "events", "Properties": {}, "Subscriptions": [{"Name": "all", "Properties": {}, "Rules": [
                  {"Name": "sql", "Properties": {"FilterType": "Sql", "CorrelationFilter": {{{{correlationFilter}}}},
                    "SqlFilter": {"SqlExpression": "size > 10"}}}]}]}]}],
              "Logging": {"Type": "File"}}, "Custom": 42}
            """);

        await Assert.That(result.Errors).IsEmpty();
        await Assert.That(result.Warnings.Select(warning => warning.Path)).IsEquivalentTo(["$.Custom"], StringComparer.Ordinal);
        await Assert.That(result.File!.NamespaceName).IsEqualTo("messaging");
        await Assert.That(result.File.Queues.Single().Description.DefaultMessageTimeToLive).IsEqualTo(TimeSpan.MaxValue);
        await Assert.That(result.File.Queues.Single().Description.LockDuration).IsEqualTo(lockDuration);
        await Assert.That(result.File.Subscriptions.Single().Rules.Single().Description)
            .IsEqualTo(new RuleDescription("sql", new SqlFilter("size > 10")));
    }

    [Test]
    public async Task Unknown_properties_give_a_warning_with_their_path()
    {
        var result = ConfigFileReader.Read("""
            {"$schema": "x", "UserConfig": {"Other": 1, "Logging": {"Level": 1}, "Namespaces": [{"Name": "ns", "Sku": {"a": 1},
              "Queues": [{"Name": "q", "Tag": 1, "Properties": {"Lock Duration": 1, "it's": 2, "a\nb": 3}}],
              "Topics": [{"Name": "t", "Properties": {"LockDuration": "PT1M"}, "Subscriptions": [{"Name": "s", "Properties": {"X": 1},
                "Rules": [{"Name": "r", "Properties": {"FilterType": "Sql", "Y": 1, "SqlFilter": {"SqlExpression": "1=1", "Z": 1},
                  "Action": {"SqlExpression": "SET a=1", "W": 1}}},
                  {"Name": "c", "Properties": {"FilterType": "Correlation", "CorrelationFilter": {"Label": "x", "Subject": 1}}}]}]}]}]}}
            """);

        await Assert.That(result.Errors).IsEmpty();
        await Assert.That(result.Warnings.Select(warning => warning.Path)).IsEquivalentTo([
            "$.$schema",
            "$.UserConfig.Other",
            "$.UserConfig.Logging.Level",
            $"{Config.Namespace}.Sku",
            $"{Config.Namespace}.Queues[0].Tag",
            $"{Config.Namespace}.Queues[0].Properties['Lock Duration']",
            $@"{Config.Namespace}.Queues[0].Properties['it\'s']",
            $@"{Config.Namespace}.Queues[0].Properties['a\nb']",
            $"{Config.Namespace}.Topics[0].Properties.LockDuration",
            $"{Config.Namespace}.Topics[0].Subscriptions[0].Properties.X",
            $"{Config.Namespace}.Topics[0].Subscriptions[0].Rules[0].Properties.Y",
            $"{Config.Namespace}.Topics[0].Subscriptions[0].Rules[0].Properties.SqlFilter.Z",
            $"{Config.Namespace}.Topics[0].Subscriptions[0].Rules[0].Properties.Action.W",
            $"{Config.Namespace}.Topics[0].Subscriptions[0].Rules[1].Properties.CorrelationFilter.Subject",
        ], StringComparer.Ordinal);
    }

    [Test]
    [Arguments(""" "RequiresPreprocessing": false, "FilterType": "Sql", "SqlFilter": {"SqlExpression": "1=1", "RequiresPreprocessing": true} """)]
    [Arguments(""" "FilterType": "Sql", "SqlFilter": {"SqlExpression": "1=1"}, "Action": null """)]
    public async Task RequiresPreprocessing_and_a_null_action_are_ignored_without_a_warning(string properties)
    {
        var file = await Config.ReadValid(Config.FileWithRule(properties));

        await Assert.That(file.Subscriptions.Single().Rules.Single().Description)
            .IsEqualTo(new RuleDescription("r", new SqlFilter("1=1")));
    }

    [Test]
    [Arguments(""" "FilterType": "Correlation", "CorrelationFilter": {"Label": "a"}, "SqlFilter": {"SqlExpression": "1=0"} """, ".SqlFilter")]
    [Arguments(""" "FilterType": "Correlation", "CorrelationFilter": {"Label": "a"}, "Action": {} """, ".Action")]
    [Arguments(""" "FilterType": "Correlation", "CorrelationFilter": {"Label": "b", "label": "a"} """, ".CorrelationFilter.label")]
    public async Task What_a_rule_does_not_use_gives_a_warning(string properties, string path)
    {
        var result = ConfigFileReader.Read(Config.FileWithRule(properties));

        await Assert.That(result.Errors).IsEmpty();
        await Assert.That(result.Warnings.Select(warning => warning.Path))
            .IsEquivalentTo([$"{Config.Namespace}.Topics[0].Subscriptions[0].Rules[0].Properties{path}"], StringComparer.Ordinal);
        await Assert.That(result.File!.Subscriptions.Single().Rules.Single().Description)
            .IsEqualTo(new RuleDescription("r", new CorrelationFilter { Label = "a" }));
    }

    [Test]
    public async Task The_last_of_repeated_conditions_is_used()
    {
        var result = ConfigFileReader.Read(Config.FileWithRule(
            """ "FilterType": "Correlation", "CorrelationFilter": {"Properties": {"a": [], "a": 1}} """));

        await Assert.That(result.Errors).IsEmpty();
        await Assert.That(result.Warnings.Count).IsEqualTo(1);
        await Assert.That(((CorrelationFilter)result.File!.Subscriptions.Single().Rules.Single().Description.Filter).Properties!["a"])
            .IsEqualTo(PropertyValue.FromInt64(1));
    }

    [Test]
    [Arguments("File", ConfigFileLogging.File)]
    [Arguments("Console", ConfigFileLogging.Console)]
    [Arguments("File,Console", ConfigFileLogging.File | ConfigFileLogging.Console)]
    [Arguments("Console,File", ConfigFileLogging.File | ConfigFileLogging.Console)]
    public async Task Logging_types_of_the_schema_are_known(string type, ConfigFileLogging expected)
    {
        var file = await Config.ReadValid(
            $$$$"""{"UserConfig": {"Namespaces": [{"Name": "ns"}], "Logging": {"Type": "{{{{type}}}}"}}}""");

        await Assert.That(file.Logging).IsEqualTo(expected);
    }

    [Test]
    public async Task An_unknown_logging_type_means_Console_and_gives_a_warning()
    {
        var result = ConfigFileReader.Read("""{"UserConfig": {"Namespaces": [{"Name": "ns"}], "Logging": {"Type": "Syslog"}}}""");

        await Assert.That(result.Errors).IsEmpty();
        await Assert.That(result.File!.Logging).IsEqualTo(ConfigFileLogging.Console);
        await Assert.That(result.Warnings.Single().Path).IsEqualTo("$.UserConfig.Logging.Type");
        await Assert.That(result.Warnings.Single().Message).Contains("\"Syslog\"");
    }

    [Test]
    public async Task Forwarding_targets_come_first()
    {
        var file = await Config.ReadValid(Config.File(
            string.Join(',',
                Config.Queue("a", """ "ForwardTo": "C", "ForwardDeadLetteredMessagesTo": "b" """),
                Config.Queue("b", """ "ForwardTo": "d" """),
                Config.Queue("c", """ "ForwardDeadLetteredMessagesTo": "d", "ForwardTo": "t" """),
                Config.Queue("d"),
                Config.Queue("e")),
            Config.Topic("t", Config.Subscription("s", """ "ForwardTo": "a" """))));

        await Assert.That(string.Join(' ', file.Queues.Select(queue => queue.Description.Name))).IsEqualTo("d c b a e");
        await Assert.That(file.Queues[0].Path).IsEqualTo($"{Config.Namespace}.Queues[3]");
    }

    [Test]
    public async Task A_subscription_can_forward_to_its_own_topic()
    {
        // Such entities can be created, and the limit of four hops stops the messages:
        // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-auto-forwarding
        var file = await Config.ReadValid(Config.File(topics: Config.Topic("t", Config.Subscription("s", """ "ForwardTo": "t" """))));

        await Assert.That(file.Subscriptions.Single().Description.ForwardTo).IsEqualTo("t");
    }

    [Test]
    public async Task A_long_chain_is_sorted()
    {
        const int Count = 20_000;
        var file = await Config.ReadValid(Config.File(string.Join(',', Enumerable.Range(0, Count)
            .Select(i => Config.Queue($"q{i}", i == Count - 1 ? "" : $""" "ForwardTo": "q{i + 1}" """)))));

        await Assert.That(file.Queues[0].Description.Name).IsEqualTo($"q{Count - 1}");
        await Assert.That(file.Queues[^1].Description.Name).IsEqualTo("q0");
    }

    [Test]
    public async Task Every_value_has_a_path()
    {
        var file = await Config.ReadValid(Config.File(
            Config.Queue("q"),
            Config.Topic("t", string.Join(',',
                Config.Subscription("s", rules: $$$$"""
                    {{{{Config.Rule}}}}, {"Name":"x","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"1=1"}}}
                    """),
                Config.Subscription("s2")))));
        const string Subscriptions = $"{Config.Namespace}.Topics[0].Subscriptions";
        var rules = file.Subscriptions[0].Rules;

        await Assert.That(file.Queues[0].GetPath("Name")).IsEqualTo($"{Config.Namespace}.Queues[0].Name");
        await Assert.That(file.Queues[0].GetPath("LockDuration")).IsEqualTo($"{Config.Namespace}.Queues[0].Properties.LockDuration");
        await Assert.That(file.Topics[0].Path).IsEqualTo($"{Config.Namespace}.Topics[0]");
        await Assert.That(file.Subscriptions[1].GetPath("Name")).IsEqualTo($"{Subscriptions}[1].Name");
        await Assert.That(file.Subscriptions[1].Rules[0].Path).IsEqualTo($"{Subscriptions}[1]");
        await Assert.That(rules[0].GetPath("Name")).IsEqualTo($"{Subscriptions}[0].Rules[0].Name");
        await Assert.That(rules[0].GetPath("Filter")).IsEqualTo($"{Subscriptions}[0].Rules[0].Properties.CorrelationFilter");
        await Assert.That(rules[1].GetPath("Filter")).IsEqualTo($"{Subscriptions}[0].Rules[1].Properties.SqlFilter.SqlExpression");
        await Assert.That(rules[1].GetPath("Action")).IsEqualTo($"{Subscriptions}[0].Rules[1].Properties.Action.SqlExpression");
    }

    private static async Task<string> ReadResource(string name)
    {
        await using var stream = typeof(ConfigFileValidTests).Assembly.GetManifestResourceStream(name)!;
        using var reader = new StreamReader(stream);
        return await reader.ReadToEndAsync();
    }
}
