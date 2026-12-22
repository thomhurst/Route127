using Route127.Azure.Broker;

namespace Route127.Azure.Filters.Tests;

/// <summary>Names, unknown values, and the conditions other than LIKE.</summary>
public class SqlConditionTests
{
    private const string True = "1 = 1";
    private const string False = "1 = 2";
    private const string Unknown = "missing = 1";
    private const string Error = "1 / 0 = 1";

    [Test]
    [Arguments(True, True, "true")]
    [Arguments(True, False, "false")]
    [Arguments(True, Unknown, "unknown")]
    [Arguments(False, True, "false")]
    [Arguments(False, False, "false")]
    [Arguments(False, Unknown, "false")]
    [Arguments(Unknown, True, "unknown")]
    [Arguments(Unknown, False, "false")]
    [Arguments(Unknown, Unknown, "unknown")]
    [Arguments(False, Error, "false")]
    [Arguments(True, Error, "error")]
    [Arguments(Unknown, Error, "error")]
    [Arguments(Error, False, "error")]
    public async Task And(string left, string right, string expected)
    {
        await Assert.That(Rules.GetTruth($"{left} AND {right}")).IsEqualTo(expected);
    }

    [Test]
    [Arguments(True, True, "true")]
    [Arguments(True, False, "true")]
    [Arguments(True, Unknown, "true")]
    [Arguments(False, True, "true")]
    [Arguments(False, False, "false")]
    [Arguments(False, Unknown, "unknown")]
    [Arguments(Unknown, True, "true")]
    [Arguments(Unknown, False, "unknown")]
    [Arguments(Unknown, Unknown, "unknown")]
    [Arguments(True, Error, "true")]
    [Arguments(False, Error, "error")]
    [Arguments(Unknown, Error, "error")]
    [Arguments(Error, True, "error")]
    public async Task Or(string left, string right, string expected)
    {
        await Assert.That(Rules.GetTruth($"{left} OR {right}")).IsEqualTo(expected);
    }

    [Test]
    [Arguments("NOT 1 = 2", "true")]
    [Arguments("NOT 1 = 1", "false")]
    [Arguments("NOT missing = 1", "unknown")]
    [Arguments("NOT NOT 1 = 1", "true")]
    // Loosest first: OR, AND, NOT, comparison, + and -, then *, / and %, then a sign.
    [Arguments("1 = 1 OR 1 = 1 AND 1 = 2", "true")]
    [Arguments("(1 = 1 OR 1 = 1) AND 1 = 2", "false")]
    [Arguments("NOT 1 = 2 AND 1 = 2", "false")]
    [Arguments("NOT (1 = 2 AND 1 = 2)", "true")]
    [Arguments("NOT 1 = 1 OR 1 = 1", "true")]
    [Arguments("NOT 2 IN (1)", "true")]
    [Arguments("2 + 3 * 4 = 14", "true")]
    [Arguments("(2 + 3) * 4 = 20", "true")]
    [Arguments("20 = 4 * (2 + 3)", "true")]
    [Arguments("10 - 3 - 2 = 5", "true")]
    [Arguments("100 / 10 * 2 = 20", "true")]
    [Arguments("17 % 10 * 2 = 14", "true")]
    [Arguments("-2 + 5 = 3", "true")]
    [Arguments("2 - -5 = +7", "true")]
    [Arguments("((((1)))) = ((1))", "true")]
    [Arguments("(((1 = 1)))", "true")]
    [Arguments("1 + 1 IN (1 + 1)", "true")]
    public async Task Binding_order(string condition, string expected)
    {
        await Assert.That(Rules.GetTruth(condition)).IsEqualTo(expected);
    }

    [Test]
    [Arguments("Color = 'red'")]
    [Arguments("Color <> 'red'")]
    [Arguments("NOT (Color = 'red')")]
    [Arguments("Color + 1 = 1")]
    [Arguments("1 + Color = 1")]
    [Arguments("-Color = 1")]
    [Arguments("Color LIKE '%'")]
    [Arguments("Color NOT LIKE '%'")]
    [Arguments("'a' LIKE Color")]
    [Arguments("'a' LIKE 'a' ESCAPE Color")]
    [Arguments("Color IN ('red')")]
    [Arguments("Color NOT IN ('red')")]
    [Arguments("NULL = NULL")]
    [Arguments("property(Color) = 1")]
    public async Task Operators_are_unknown_for_a_missing_or_null_property(string condition)
    {
        await Assert.That(Rules.GetTruth(condition)).IsEqualTo("unknown");
        await Assert.That(Rules.GetTruth(condition, Rules.Message(("Color", null)))).IsEqualTo("unknown");
    }

    [Test]
    [Arguments("Color IS NULL", "true", "true", "false")]
    [Arguments("Color IS NOT NULL", "false", "false", "true")]
    [Arguments("EXISTS(Color)", "false", "true", "true")]
    [Arguments("NOT EXISTS(Color)", "true", "false", "false")]
    [Arguments("exists ( user.[color] )", "false", "true", "true")]
    public async Task Null_and_missing_properties_differ_only_for_EXISTS(string condition, string missing, string isNull, string hasValue)
    {
        await Assert.That(Rules.GetTruth(condition)).IsEqualTo(missing);
        await Assert.That(Rules.GetTruth(condition, Rules.Message(("Color", null)))).IsEqualTo(isNull);
        await Assert.That(Rules.GetTruth(condition, Rules.Message(("Color", "red")))).IsEqualTo(hasValue);
    }

    [Test]
    [Arguments("Encoded = Encoded", "unknown")]
    [Arguments("Encoded + 1 = 1", "unknown")]
    [Arguments("Encoded LIKE '%'", "unknown")]
    [Arguments("Encoded IN (1)", "unknown")]
    [Arguments("EXISTS(Encoded)", "true")]
    [Arguments("Encoded IS NULL", "false")]
    public async Task Encoded_value_exists_but_is_unknown(string condition, string expected)
    {
        var message = Rules.Message(("Encoded", PropertyValue.FromEncoded([1])));

        await Assert.That(Rules.GetTruth(condition, message)).IsEqualTo(expected);
    }

    [Test]
    [Arguments("'a' IN ('b', 'a')", "true")]
    [Arguments("'a' IN ('b', 'c')", "false")]
    [Arguments("'a' NOT IN ('b', 'c')", "true")]
    [Arguments("'a' IN (missing, 'a')", "true")]
    [Arguments("'a' NOT IN (missing, 'a')", "false")]
    [Arguments("'a' IN (missing, 'b')", "unknown")]
    [Arguments("'a' NOT IN ('b', NULL)", "unknown")]
    [Arguments("'a' IN ('a', 1 / 0)", "true")]
    [Arguments("'a' IN (1 / 0, 'a')", "error")]
    [Arguments("2 IN (1, 2.0)", "true")]
    public async Task In_ignores_unknown_items_unless_nothing_else_matches(string condition, string expected)
    {
        await Assert.That(Rules.GetTruth(condition)).IsEqualTo(expected);
    }

    [Test]
    [Arguments("ContentType")]
    [Arguments("CorrelationId")]
    [Arguments("Label")]
    [Arguments("MessageId")]
    [Arguments("ReplyTo")]
    [Arguments("ReplyToSessionId")]
    [Arguments("SessionId")]
    [Arguments("To")]
    [Arguments("PartitionKey")]
    [Arguments("ViaPartitionKey")]
    [Arguments("DeadLetterSource")]
    [Arguments("DeliveryCount")]
    [Arguments("EnqueuedSequenceNumber")]
    [Arguments("SequenceNumber")]
    [Arguments("EnqueuedTimeUtc")]
    [Arguments("ExpiresAtUtc")]
    [Arguments("LockedUntilUtc")]
    [Arguments("ScheduledEnqueueTimeUtc")]
    [Arguments("TimeToLive")]
    [Arguments("LockToken")]
    public async Task System_property(string name)
    {
        object value = name switch
        {
            "DeliveryCount" or "EnqueuedSequenceNumber" or "SequenceNumber" => 5L,
            "EnqueuedTimeUtc" or "ExpiresAtUtc" or "LockedUntilUtc" or "ScheduledEnqueueTimeUtc" => DateTimeOffset.UnixEpoch,
            "TimeToLive" => TimeSpan.FromMinutes(1),
            "LockToken" => Guid.Parse("0b9a1c4e-3a55-4b7e-8a43-6f0a5b1f7c11"),
            _ => "text",
        };
        var message = Rules.SystemMessage((name, value));

        await Assert.That(Rules.GetTruth($"SYS.{name.ToLowerInvariant()} = @value", message, ("@value", value))).IsEqualTo("true");
        await Assert.That(Rules.GetTruth($"property('Sys.{name}') = @value", message, ("@value", value))).IsEqualTo("true");
        await Assert.That(Rules.GetTruth($"sys.{name} = @value", null, ("@value", value))).IsEqualTo("unknown");
        await Assert.That(Rules.GetTruth($"sys.{name} IS NULL")).IsEqualTo("true");
        await Assert.That(Rules.GetTruth($"EXISTS(sys.{name})")).IsEqualTo("false");
        await Assert.That(Rules.GetTruth($"{name} = @value", message, ("@value", value))).IsEqualTo("unknown");
    }

    [Test]
    [Arguments("sys.Subject = 'a'")]
    [Arguments("sys.[subject] = 'a'")]
    [Arguments("p('sys.Subject') = 'a'")]
    public async Task Subject_is_the_label(string condition)
    {
        await Assert.That(Rules.GetTruth(condition, Rules.SystemMessage(("Label", "a")))).IsEqualTo("true");
    }

    [Test]
    [Arguments("sys.Colour = 'a'")]
    [Arguments("sys.Colour IS NULL")]
    [Arguments("EXISTS(sys.Colour)")]
    [Arguments("property('sys.Colour') = 'a'")]
    [Arguments("property(1) = 'a'")]
    public async Task Unknown_system_property_and_invalid_argument_are_errors_at_evaluation(string condition)
    {
        await Assert.That(Rules.GetTruth(condition)).IsEqualTo("error");
    }

    [Test]
    [Arguments("a_1 = 1", "A_1")]
    [Arguments("user.a = 1", "a")]
    [Arguments("USER.a = 1", "a")]
    [Arguments("[a b] = 1", "a b")]
    [Arguments("\"a\"\"b\" = 1", "a\"b")]
    [Arguments("[and] = 1", "AND")]
    [Arguments("p = 1", "p")]
    [Arguments("newid = 1", "newid")]
    [Arguments("property = 1", "property")]
    [Arguments("sys = 1", "sys")]
    [Arguments("user = 1", "user")]
    [Arguments("[sys.Label] = 1", "sys.Label")]
    [Arguments("größe = 1", "größe")]
    [Arguments("property('a' ) = 1", "a")]
    [Arguments("P(property('b')) = 1", "a")]
    public async Task Name_of_an_application_property(string condition, string name)
    {
        await Assert.That(Rules.GetTruth(condition, Rules.Message((name, 1), ("b", "a")))).IsEqualTo("true");
    }

    [Test]
    public async Task Newid_gives_a_new_value_for_each_use()
    {
        await Assert.That(Rules.GetTruth("newid() <> NEWID()")).IsEqualTo("true");
        await Assert.That(Rules.GetTruth("newid() IN (newid())")).IsEqualTo("false");
    }

    [Test]
    public async Task Parameters_are_compared_without_regard_to_case_and_copied()
    {
        var parameters = new Dictionary<string, PropertyValue> { ["@Color"] = PropertyValue.FromString("red") };
        var rule = Rules.Compile(new SqlFilter("Color = @COLOR", parameters));
        parameters["@Color"] = PropertyValue.FromString("blue");

        await Assert.That(rule.Evaluate(Rules.Message(("Color", "red"))).Outcome).IsEqualTo(RuleOutcome.Match);
    }

    [Test]
    public async Task Errors_do_not_show_values_of_the_message()
    {
        var message = Rules.Message(("a", "sys.secret"), ("b", "secret"));
        string[] conditions = ["property(a) = 1", "a - b = 1", "-a = 1", "'x' LIKE 'x' ESCAPE a", "'x' LIKE a ESCAPE 's'", "property(b) / 0 = 1 OR 1 / 0 = 1"];

        foreach (var condition in conditions)
        {
            var result = Rules.Compile(condition).Evaluate(message);

            await Assert.That(result.Outcome).IsEqualTo(RuleOutcome.Error);
            await Assert.That(result.ActionFailed).IsFalse();
            await Assert.That(result.Error).IsNotEmpty();
            await Assert.That(result.Error!).DoesNotContain("secret");
        }
    }
}
