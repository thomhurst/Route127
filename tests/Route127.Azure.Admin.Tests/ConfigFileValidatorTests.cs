using Route127.Azure.Broker;
using Route127.Azure.Filters;

namespace Route127.Azure.Admin.Tests;

/// <summary>Values that the reader accepts but the broker refuses.</summary>
public class ConfigFileValidatorTests
{
    private const string Subscription = $"{Config.Namespace}.Topics[0].Subscriptions[0]";
    private const string Rule = $"{Subscription}.Rules[0]";
    private const string LongDuration = "P10675199DT2H48M5.4775807S";

    [Test]
    [Arguments("LockDuration", "\"PT10M\"", "\"PT10M\" is not allowed. Use a duration from PT5S to PT5M.")]
    [Arguments("LockDuration", "\"PT4.9S\"", "\"PT4.9S\" is not allowed. Use a duration from PT5S to PT5M.")]
    [Arguments("DefaultMessageTimeToLive", "\"PT0S\"", $"\"PT0S\" is not allowed. Use a duration from PT1S to {LongDuration}.")]
    [Arguments("DuplicateDetectionHistoryTimeWindow", "\"P8D\"", "\"P8D\" is not allowed. Use a duration from PT5S to P7D.")]
    [Arguments("MaxDeliveryCount", "0", "0 is not allowed. Use a whole number from 1 to 2147483647.")]
    public async Task A_value_out_of_range_gives_its_path_and_the_allowed_values(string property, string value, string message)
    {
        var errors = GetErrors(Config.File(Config.Queue("q", $"\"{property}\": {value}")));

        await AssertErrors(errors, new ConfigFileProblem($"{Config.Namespace}.Queues[0].Properties.{property}", message));
    }

    [Test]
    public async Task Topics_and_subscriptions_are_checked_too()
    {
        var subscription = Config.Subscription("s", "\"LockDuration\": \"PT1S\"");
        var errors = GetErrors(Config.File(topics: Config.Topic("t", subscription, "\"DefaultMessageTimeToLive\": \"-PT1M\"")));

        await AssertErrors(
            errors,
            new($"{Config.Namespace}.Topics[0].Properties.DefaultMessageTimeToLive",
                $"\"-PT1M\" is not allowed. Use a duration from PT1S to {LongDuration}."),
            new($"{Subscription}.Properties.LockDuration", "\"PT1S\" is not allowed. Use a duration from PT5S to PT5M."));
    }

    // Aspire's own tests use a time to live of one minute, and the schema allows at most one hour and ten deliveries.
    [Test]
    [Arguments("\"DefaultMessageTimeToLive\": \"PT1M\"")]
    [Arguments("\"DefaultMessageTimeToLive\": \"P14D\"")]
    [Arguments($"\"DefaultMessageTimeToLive\": \"{LongDuration}\"")]
    [Arguments("\"MaxDeliveryCount\": 100")]
    [Arguments("\"LockDuration\": \"PT5S\"")]
    [Arguments("\"DuplicateDetectionHistoryTimeWindow\": \"PT5S\"")]
    public async Task Values_that_only_the_schema_refuses_are_accepted(string property) =>
        await Assert.That(GetErrors(Config.File(Config.Queue("q", property)))).IsEmpty();

    [Test]
    public async Task Errors_of_the_reader_come_first_and_are_not_repeated()
    {
        var first = Config.Queue("a", "\"RequiresSession\": 1, \"LockDuration\": \"PT10M\"");
        var second = """{"Name": "", "Properties": {"MaxDeliveryCount": 0}}""";

        var errors = GetErrors(Config.File($"{first}, {second}"));

        await Assert.That(string.Join('\n', errors.Select(error => error.Path))).IsEqualTo(string.Join(
            '\n',
            $"{Config.Namespace}.Queues[0].Properties.RequiresSession",
            $"{Config.Namespace}.Queues[1].Name",
            $"{Config.Namespace}.Queues[0].Properties.LockDuration",
            $"{Config.Namespace}.Queues[1].Properties.MaxDeliveryCount"));
        await Assert.That(errors[1].Message).IsEqualTo("The name is missing.");
    }

    [Test]
    public async Task Text_that_is_not_JSON_gives_only_the_error_of_the_reader() =>
        await Assert.That(GetErrors("{").Single().Path).IsEqualTo("$");

    [Test]
    [Arguments("-a", "\"-a\" is not allowed. The value supplied must start with a letter or a digit.")]
    [Arguments("a\\nb", "\"a\\nb\" is not allowed. 'a b' contains characters")]
    public async Task A_refused_name_gives_one_line_with_the_reason(string name, string message)
    {
        var error = GetErrors(Config.File(Config.Queue(name))).Single();

        await Assert.That(error.Path).IsEqualTo($"{Config.Namespace}.Queues[0].Name");
        await Assert.That(error.Message).StartsWith(message);
        await Assert.That(error.Message.Any(char.IsControl)).IsFalse();
    }

    [Test]
    public async Task Both_SQL_expressions_of_a_rule_are_checked()
    {
        var errors = GetErrors(Config.FileWithRule(
            """ "FilterType": "Sql", "SqlFilter": {"SqlExpression": "size >"}, "Action": {"SqlExpression": "SET"} """));

        await Assert.That(errors.Count).IsEqualTo(2);
        await Assert.That(errors[0].Path).IsEqualTo($"{Rule}.Properties.SqlFilter.SqlExpression");
        await Assert.That(errors[0].Message).StartsWith("\"size >\" is not allowed. Invalid filter expression at position ");
        await Assert.That(errors[1].Path).IsEqualTo($"{Rule}.Properties.Action.SqlExpression");
        await Assert.That(errors[1].Message).StartsWith("\"SET\" is not allowed. Invalid action expression at position ");
    }

    [Test]
    public async Task An_expression_that_is_too_long_does_not_hide_an_error_in_the_action()
    {
        var expression = $"a = '{new string('x', 1024)}'";
        var errors = GetErrors(Config.FileWithRule(
            $$""" "FilterType": "Sql", "SqlFilter": {"SqlExpression": "{{expression}}"}, "Action": {"SqlExpression": "SET"} """));

        await Assert.That(errors.Count).IsEqualTo(2);
        await Assert.That(errors[0].Message).EndsWith("must have at most 1024 characters.");
        await Assert.That(errors[1].Path).IsEqualTo($"{Rule}.Properties.Action.SqlExpression");
    }

    [Test]
    public async Task Valid_rules_give_no_error()
    {
        var rules = Config.Rule + """
            , {"Name": "sql", "Properties": {"FilterType": "Sql", "SqlFilter": {"SqlExpression": "size > 10"}, "Action": {"SqlExpression": "SET big = TRUE"}}}
            """;

        await Assert.That(GetErrors(Config.File(topics: Config.Topic("t", Config.Subscription("s", rules: rules))))).IsEmpty();
    }

    [Test]
    public async Task Premium_reads_the_message_limit_of_queues_and_topics()
    {
        const string Properties = """ "MaxMessageSizeInKilobytes": 102400 """;
        var json = Config.File(Config.Queue("q", Properties) + "," + Config.Queue("default"), Config.Topic("t", properties: Properties));

        var premium = ConfigFileReader.Read(json, NamespaceTier.Premium);
        var standard = ConfigFileReader.Read(json);

        await Assert.That(premium.Warnings).IsEmpty();
        await Assert.That(GetErrors(json, NamespaceTier.Premium)).IsEmpty();
        await Assert.That(premium.File!.Queues.Select(queue => queue.Description.MaxMessageSizeInKilobytes)).IsEquivalentTo(new long?[] { 102_400, null });
        await Assert.That(premium.File.Topics.Single().Description.MaxMessageSizeInKilobytes).IsEqualTo(102_400);
        await Assert.That(standard.Warnings.Count).IsEqualTo(2);
        await Assert.That(standard.File!.Topics.Single().Description.MaxMessageSizeInKilobytes).IsNull();
    }

    [Test]
    [Arguments("102401")]
    [Arguments("0")]
    [Arguments("1.5")]
    public async Task Premium_refuses_a_message_limit_that_is_out_of_range(string value)
    {
        var errors = GetErrors(Config.File(Config.Queue("q", $"\"MaxMessageSizeInKilobytes\": {value}")), NamespaceTier.Premium);

        await AssertErrors(errors, new ConfigFileProblem(
            $"{Config.Namespace}.Queues[0].Properties.MaxMessageSizeInKilobytes", $"{value} is not allowed. Use a whole number from 1 to 102400."));
    }

    private static IReadOnlyList<ConfigFileProblem> GetErrors(string json, NamespaceTier tier = NamespaceTier.Standard) =>
        ConfigFileValidator.GetErrors(ConfigFileReader.Read(json, tier), new RuleCompiler(), tier);

    private static async Task AssertErrors(IReadOnlyList<ConfigFileProblem> errors, params ConfigFileProblem[] expected) =>
        await Assert.That(string.Join('\n', errors)).IsEqualTo(string.Join<ConfigFileProblem>('\n', expected));
}
