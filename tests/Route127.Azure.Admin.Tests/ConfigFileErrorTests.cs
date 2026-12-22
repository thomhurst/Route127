namespace Route127.Azure.Admin.Tests;

/// <summary>Files that must be refused, with a path and a message that says what to do.</summary>
public class ConfigFileErrorTests
{
    private const string Rule = $"{Config.Namespace}.Topics[0].Subscriptions[0].Rules[0]";

    [Test]
    [Arguments("", 1, 1)]
    [Arguments("{", 1, 2)]
    [Arguments("{\n  \"a\" 1}", 2, 7)]
    [Arguments("{\r\n\r\n  \"é😀\" 1}", 3, 9)]
    [Arguments("{} {}", 1, 4)]
    public async Task Invalid_JSON_gives_the_line_and_position(string json, int line, int position)
    {
        await Config.ExpectError(json, "$", $"line {line}, position {position}.");
        await Assert.That(ConfigFileReader.Read(json).File).IsNull();
        await Assert.That(ConfigFileReader.Read(json).Errors[0].Message).DoesNotContain("LineNumber");
    }

    [Test]
    [Arguments("[]", "$")]
    [Arguments("null", "$")]
    [Arguments("{}", "$.UserConfig")]
    [Arguments("""{"UserConfig": null}""", "$.UserConfig")]
    [Arguments("""{"UserConfig": []}""", "$.UserConfig")]
    public async Task A_wrong_root_gives_the_expected_structure(string json, string path)
    {
        await Config.ExpectError(json, path, """{"UserConfig":{"Namespaces":[""");
    }

    [Test]
    [Arguments("{}", 0)]
    [Arguments("""{"Namespaces": null}""", 0)]
    [Arguments("""{"Namespaces": []}""", 0)]
    [Arguments("""{"Namespaces": [{"Name": "a"}, {"Name": "b"}]}""", 2)]
    public async Task The_file_must_have_one_namespace(string userConfig, int count)
    {
        await Config.ExpectError($$"""{"UserConfig": {{userConfig}}}""", "$.UserConfig.Namespaces", $"is {count},", "must be 1");
    }

    [Test]
    [Arguments("{}")]
    [Arguments("""{"Name": null}""")]
    [Arguments("""{"Name": ""}""")]
    public async Task A_name_is_needed(string item)
    {
        await Config.ExpectError(
            $$$$"""{"UserConfig": {"Namespaces": [{{{{item}}}}]}}""", $"{Config.Namespace}.Name", "name is missing");
        await Config.ExpectError(Config.File(item), $"{Config.Namespace}.Queues[0].Name", "name is missing");
        await Config.ExpectError(Config.File(topics: item), $"{Config.Namespace}.Topics[0].Name", "name is missing");
        await Config.ExpectError(
            Config.File(topics: Config.Topic("t", item)), $"{Config.Namespace}.Topics[0].Subscriptions[0].Name", "name is missing");
        await Config.ExpectError(
            Config.File(topics: Config.Topic("t", Config.Subscription("s", rules: Config.Rule.Replace("\"r\"", "null")))),
            $"{Rule}.Name",
            "name is missing");
    }

    [Test]
    public async Task Names_must_be_unique_without_regard_to_case()
    {
        await Config.ExpectError(
            Config.File($"{Config.Queue("q")}, {Config.Queue("Q")}"),
            $"{Config.Namespace}.Queues[1].Name", "\"Q\"", $"{Config.Namespace}.Queues[0]");
        await Config.ExpectError(
            Config.File(Config.Queue("a"), Config.Topic("a")),
            $"{Config.Namespace}.Topics[0].Name", "\"a\"", $"{Config.Namespace}.Queues[0]");
        await Config.ExpectError(
            Config.File(topics: Config.Topic("t", $"{Config.Subscription("s")}, {Config.Subscription("s")}")),
            $"{Config.Namespace}.Topics[0].Subscriptions[1].Name", "\"s\"");
        await Config.ExpectError(
            Config.File(topics: Config.Topic("t", Config.Subscription("s", rules: $"{Config.Rule}, {Config.Rule}"))),
            $"{Config.Namespace}.Topics[0].Subscriptions[0].Rules[1].Name", "\"r\"");
    }

    [Test]
    public async Task Subscriptions_and_rules_need_unique_names_only_where_they_are()
    {
        var subscriptions = $"{Config.Subscription("a", rules: Config.Rule)}, {Config.Subscription("b", rules: Config.Rule)}";

        var file = await Config.ReadValid(Config.File(topics: $"{Config.Topic("a", subscriptions)}, {Config.Topic("b", subscriptions)}"));

        await Assert.That(file.Subscriptions.Count).IsEqualTo(4);
    }

    [Test]
    [Arguments("LockDuration", "\"10 minutes\"", "\"10 minutes\"", "PT1M")]
    [Arguments("LockDuration", "\"\"", "\"\"", "PT1M")]
    [Arguments("LockDuration", "60", "60", "PT1M")]
    [Arguments("LockDuration", "\"P10675200D\"", "\"P10675200D\"", "P10675199DT2H48M5.4775807S")]
    [Arguments("LockDuration", "\"\\ud800\"", "\"\\ud800\"", "PT1M")]
    [Arguments("DefaultMessageTimeToLive", "{}", "An object", "PT1M")]
    [Arguments("DuplicateDetectionHistoryTimeWindow", "[]", "An array", "PT1M")]
    [Arguments("MaxDeliveryCount", "\"3\"", "\"3\"", "whole number")]
    [Arguments("MaxDeliveryCount", "1.5", "1.5", "whole number")]
    [Arguments("MaxDeliveryCount", "2147483648", "2147483648", "2147483647")]
    [Arguments("RequiresSession", "\"true\"", "\"true\"", "true or false")]
    [Arguments("RequiresDuplicateDetection", "1", "1", "true or false")]
    [Arguments("DeadLetteringOnMessageExpiration", "0", "0", "true or false")]
    [Arguments("ForwardTo", "false", "false", "string")]
    [Arguments("ForwardDeadLetteredMessagesTo", "\"\\ud800\"", "\"\\ud800\"", "string")]
    public async Task A_value_of_the_wrong_type_gives_the_value_and_what_is_allowed(
        string property, string value, string shown, string allowed)
    {
        await Config.ExpectError(
            Config.File(Config.Queue("q", $"\"{property}\": {value}")),
            $"{Config.Namespace}.Queues[0].Properties.{property}", $"{shown} is not allowed.", allowed);
    }

    [Test]
    [Arguments("""{"Namespaces": {}}""", "$.UserConfig.Namespaces", "An object")]
    [Arguments("""{"Namespaces": [1]}""", "$.UserConfig.Namespaces[0]", "1")]
    [Arguments("""{"Namespaces": [{"Name": 1}]}""", $"{Config.Namespace}.Name", "1")]
    [Arguments("""{"Namespaces": [{"Name": "a", "Queues": {}}]}""", $"{Config.Namespace}.Queues", "An object")]
    [Arguments("""{"Namespaces": [{"Name": "a", "Queues": [null]}]}""", $"{Config.Namespace}.Queues[0]", "null")]
    [Arguments("""{"Namespaces": [{"Name": "a", "Topics": "t"}]}""", $"{Config.Namespace}.Topics", "\"t\"")]
    [Arguments("""{"Namespaces": [{"Name": "a"}], "Logging": "File"}""", "$.UserConfig.Logging", "\"File\"")]
    [Arguments("""{"Namespaces": [{"Name": "a"}], "Logging": {"Type": 1}}""", "$.UserConfig.Logging.Type", "1")]
    [Arguments("""{"Namespaces": [{"Name": "a", "\ud800": 1}]}""", Config.Namespace, "escape sequence")]
    public async Task A_part_of_the_wrong_type_is_refused(string userConfig, string path, string text)
    {
        await Config.ExpectError($$"""{"UserConfig": {{userConfig}}}""", path, text);
    }

    [Test]
    [Arguments(""" "FilterType": "SqlFilter", "SqlFilter": {"SqlExpression": "1=1"}, "Action": {"SqlExpression": "SET a=1"} """, "\"SqlFilter\"")]
    [Arguments(""" "FilterType": "", "CorrelationFilter": {"Label": "a"} """, "\"\"")]
    [Arguments(""" "CorrelationFilter": {"Label": "a"} """, "missing")]
    [Arguments("", "missing")]
    public async Task An_unknown_filter_type_is_refused(string properties, string text)
    {
        var json = Config.FileWithRule(properties);

        await Config.ExpectError(json, $"{Rule}.Properties.FilterType", text, "Correlation, Sql");
        await Assert.That(ConfigFileReader.Read(json).Warnings).IsEmpty();
    }

    [Test]
    [Arguments("")]
    [Arguments(""", "SqlFilter": null""")]
    [Arguments(""", "SqlFilter": {}""")]
    [Arguments(""", "SqlFilter": {"SqlExpression": ""}, "Action": {"SqlExpression": "SET a = 1"}""")]
    [Arguments(""", "CorrelationFilter": {"Label": "a"}""")]
    public async Task A_Sql_rule_needs_an_expression(string filter)
    {
        var json = Config.FileWithRule($"\"FilterType\": \"Sql\"{filter}");

        await Config.ExpectError(json, $"{Rule}.Properties.SqlFilter.SqlExpression", "SqlExpression is missing");
        await Assert.That(ConfigFileReader.Read(json).Warnings).IsEmpty();
    }

    [Test]
    [Arguments("")]
    [Arguments(""", "CorrelationFilter": {}""")]
    [Arguments(""", "CorrelationFilter": {"Label": null, "Properties": {}, "RequiresPreprocessing": true}""")]
    public async Task A_Correlation_rule_needs_a_condition(string filter)
    {
        await Config.ExpectError(
            Config.FileWithRule($"\"FilterType\": \"Correlation\"{filter}"),
            $"{Rule}.Properties.CorrelationFilter", "no condition", "Label", "Properties");
    }

    [Test]
    [Arguments(""" "FilterType": 1 """, ".FilterType")]
    [Arguments(""" "FilterType": "Sql", "SqlFilter": "1=1" """, ".SqlFilter")]
    [Arguments(""" "FilterType": "Sql", "SqlFilter": {"SqlExpression": 1} """, ".SqlFilter.SqlExpression")]
    [Arguments(""" "FilterType": "Sql", "SqlFilter": {"SqlExpression": "1=1"}, "Action": "SET a=1" """, ".Action")]
    [Arguments(""" "FilterType": "Sql", "SqlFilter": {"SqlExpression": "1=1"}, "Action": {"SqlExpression": 1} """, ".Action.SqlExpression")]
    [Arguments(""" "FilterType": "Correlation", "CorrelationFilter": "a" """, ".CorrelationFilter")]
    [Arguments(""" "FilterType": "Correlation", "CorrelationFilter": {"Label": 1} """, ".CorrelationFilter.Label")]
    [Arguments(""" "FilterType": "Correlation", "CorrelationFilter": {"Properties": []} """, ".CorrelationFilter.Properties")]
    [Arguments(""" "FilterType": "Correlation", "CorrelationFilter": {"Properties": {"a": null}} """, ".CorrelationFilter.Properties.a")]
    [Arguments(""" "FilterType": "Correlation", "CorrelationFilter": {"Properties": {"a b": {}}} """, ".CorrelationFilter.Properties['a b']")]
    [Arguments(""" "FilterType": "Correlation", "CorrelationFilter": {"Properties": {"a": 9223372036854775808}} """, ".CorrelationFilter.Properties.a")]
    [Arguments(""" "FilterType": "Correlation", "CorrelationFilter": {"Properties": {"a": 1e999}} """, ".CorrelationFilter.Properties.a")]
    public async Task A_part_of_a_rule_with_the_wrong_type_is_refused(string properties, string path)
    {
        await Config.ExpectError(Config.FileWithRule(properties), $"{Rule}.Properties{path}", "is not allowed.");
    }

    [Test]
    [Arguments("ForwardTo")]
    [Arguments("ForwardDeadLetteredMessagesTo")]
    public async Task A_forwarding_target_must_be_a_queue_or_topic_in_the_file(string property)
    {
        var missing = $"\"{property}\": \"missing\"";

        await Config.ExpectError(
            Config.File(Config.Queue("q", missing)), $"{Config.Namespace}.Queues[0].Properties.{property}", "\"missing\"");
        await Config.ExpectError(
            Config.File(topics: Config.Topic("t", Config.Subscription("missing", missing))),
            $"{Config.Namespace}.Topics[0].Subscriptions[0].Properties.{property}", "\"missing\"");
    }

    [Test]
    [Arguments("ForwardTo")]
    [Arguments("ForwardDeadLetteredMessagesTo")]
    public async Task Queues_cannot_forward_in_a_circle(string property)
    {
        await Config.ExpectError(
            Config.File(Config.Queue("a", $"\"{property}\": \"A\"")),
            $"{Config.Namespace}.Queues[0].Properties.{property}", "circle: \"a\".");
        await Config.ExpectError(
            Config.File(string.Join(',',
                Config.Queue("before", """ "ForwardTo": "a" """),
                Config.Queue("a", $"\"{property}\": \"b\""),
                Config.Queue("b", """ "ForwardDeadLetteredMessagesTo": "c", "ForwardTo": "after" """),
                Config.Queue("c", """ "ForwardTo": "a" """),
                Config.Queue("after"))),
            $"{Config.Namespace}.Queues[1].Properties.{property}", "circle: \"a\", \"b\", \"c\".");
    }

    [Test]
    public async Task Every_circle_is_reported()
    {
        var result = ConfigFileReader.Read(Config.File(string.Join(',',
            Config.Queue("a", """ "ForwardTo": "b", "ForwardDeadLetteredMessagesTo": "c" """),
            Config.Queue("b", """ "ForwardTo": "a" """),
            Config.Queue("c", """ "ForwardTo": "c" """))));

        await Assert.That(result.Errors.Select(error => error.Path)).IsEquivalentTo([
            $"{Config.Namespace}.Queues[0].Properties.ForwardTo",
            $"{Config.Namespace}.Queues[2].Properties.ForwardTo",
        ], StringComparer.Ordinal);
    }

    [Test]
    public async Task All_errors_are_reported_together()
    {
        const string WithoutName = """{"Properties": {"LockDuration": "PT10M"}}""";
        var result = ConfigFileReader.Read(Config.File(
            $"{WithoutName}, {Config.Queue("q", """ "MaxDeliveryCount": true, "ForwardTo": "x" """)}"));

        await Assert.That(result.Errors.Select(error => error.Path)).IsEquivalentTo([
            $"{Config.Namespace}.Queues[0].Name",
            $"{Config.Namespace}.Queues[1].Properties.MaxDeliveryCount",
            $"{Config.Namespace}.Queues[1].Properties.ForwardTo",
        ], StringComparer.Ordinal);

        // The caller checks the ranges of the rest, so the entities have to be there.
        await Assert.That(result.File!.Queues.Count).IsEqualTo(2);
        await Assert.That(result.File.Queues[0].Description.LockDuration).IsEqualTo(TimeSpan.FromMinutes(10));
        await Assert.That(result.File.Queues[1].Description.MaxDeliveryCount).IsEqualTo(3);
    }

    [Test]
    public async Task An_error_reads_as_its_path_and_message()
    {
        var error = ConfigFileReader.Read(Config.File(Config.Queue("q", """ "RequiresSession": 1 """))).Errors.Single();

        await Assert.That(error.ToString())
            .IsEqualTo("$.UserConfig.Namespaces[0].Queues[0].Properties.RequiresSession: 1 is not allowed. Use true or false.");
    }

    [Test]
    public async Task A_long_value_is_shortened_and_never_breaks_the_line()
    {
        var error = ConfigFileReader
            .Read(Config.File(Config.Queue("q", $"\"ForwardTo\": \"a\\n{new string('b', 5000)}\""))).Errors.Single();

        await Assert.That(error.Message).Contains("\"a\\nbbb");
        await Assert.That(error.Message).DoesNotContain("\n");
        await Assert.That(error.Message.Length).IsLessThan(200);
    }

    [Test]
    public async Task Long_property_names_that_differ_only_at_the_end_have_their_own_errors()
    {
        var start = $"a {new string('b', 200)}";
        var result = ConfigFileReader.Read(Config.FileWithRule(
            $$$"""
            "FilterType": "Correlation", "CorrelationFilter": {"Properties": {"{{{start}}}1": null, "{{{start}}}2": null}}
            """));

        await Assert.That(result.Errors.Select(error => error.Path)).IsEquivalentTo([
            $"{Rule}.Properties.CorrelationFilter.Properties['{start}1']",
            $"{Rule}.Properties.CorrelationFilter.Properties['{start}2']",
        ], StringComparer.Ordinal);
    }

    [Test]
    public async Task Half_of_a_surrogate_pair_in_the_text_is_not_an_exception()
    {
        var file = await Config.ReadValid(Config.File(Config.Queue("\ud800")));

        await Assert.That(file.Queues.Single().Description.Name).IsEqualTo("\ufffd");
    }
}
