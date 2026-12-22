using Route127.Azure.Broker;
using Route127.Testing;

namespace Route127.Azure.Filters.Tests;

public class CorrelationFilterTests
{
    private static readonly Guid Id = Guid.Parse("0b9a1c4e-3a55-4b7e-8a43-6f0a5b1f7c11");

    [Test]
    [Arguments("CorrelationId")]
    [Arguments("MessageId")]
    [Arguments("To")]
    [Arguments("ReplyTo")]
    [Arguments("Label")]
    [Arguments("SessionId")]
    [Arguments("ReplyToSessionId")]
    [Arguments("ContentType")]
    public async Task System_property_is_compared_with_regard_to_case(string name)
    {
        var filter = name switch
        {
            "CorrelationId" => new CorrelationFilter { CorrelationId = "a" },
            "MessageId" => new CorrelationFilter { MessageId = "a" },
            "To" => new CorrelationFilter { To = "a" },
            "ReplyTo" => new CorrelationFilter { ReplyTo = "a" },
            "Label" => new CorrelationFilter { Label = "a" },
            "SessionId" => new CorrelationFilter { SessionId = "a" },
            "ReplyToSessionId" => new CorrelationFilter { ReplyToSessionId = "a" },
            _ => new CorrelationFilter { ContentType = "a" },
        };
        var rule = Rules.Compile(filter);

        await Assert.That(rule.Evaluate(Rules.SystemMessage((name, "a")))).IsEqualTo(new RuleEvaluation(RuleOutcome.Match, null, null));
        await Assert.That(rule.Evaluate(Rules.SystemMessage((name, "A"))).Outcome).IsEqualTo(RuleOutcome.NoMatch);
        await Assert.That(rule.Evaluate(Rules.SystemMessage((name, null))).Outcome).IsEqualTo(RuleOutcome.NoMatch);
        await Assert.That(rule.Evaluate(Rules.Message((name, "a"))).Outcome).IsEqualTo(RuleOutcome.NoMatch);
    }

    [Test]
    public async Task Every_condition_must_hold()
    {
        var rule = Rules.Compile(new CorrelationFilter
        {
            Label = "Important",
            ReplyTo = "johndoe@contoso.com",
            Properties = Rules.ToProperties([("color", "Red"), ("size", 1)]),
        });

        await Assert.That(Evaluate("Important", "johndoe@contoso.com", "Red", 1)).IsEqualTo(RuleOutcome.Match);
        await Assert.That(Evaluate("Other", "johndoe@contoso.com", "Red", 1)).IsEqualTo(RuleOutcome.NoMatch);
        await Assert.That(Evaluate("Important", "other", "Red", 1)).IsEqualTo(RuleOutcome.NoMatch);
        await Assert.That(Evaluate("Important", "johndoe@contoso.com", "red", 1)).IsEqualTo(RuleOutcome.NoMatch);
        await Assert.That(Evaluate("Important", "johndoe@contoso.com", "Red", 2)).IsEqualTo(RuleOutcome.NoMatch);

        RuleOutcome Evaluate(string label, string replyTo, string color, int size) => rule.Evaluate(new FakeMessagePropertyReader(
            Rules.ToProperties([("Color", color), ("Size", size)]), Rules.ToProperties([("Label", label), ("ReplyTo", replyTo)]))).Outcome;
    }

    public static IEnumerable<Func<(object? Expected, object? Actual, bool IsMatch)>> PropertyValues()
    {
        yield return () => ("a", "a", true);
        yield return () => ("a", "A", false);
        yield return () => (1, 1L, true);
        yield return () => (1L, 1, true);
        yield return () => (1, 2, false);
        yield return () => (1, 1.0, false);
        yield return () => (1, "1", false);
        yield return () => (1, true, false);
        yield return () => (1.5, 1.5, true);
        yield return () => (0.0, -0.0, true);
        yield return () => (true, true, true);
        yield return () => (true, false, false);
        yield return () => (DateTimeOffset.UnixEpoch, DateTimeOffset.UnixEpoch, true);
        yield return () => (TimeSpan.FromTicks(1), TimeSpan.FromTicks(1), true);
        yield return () => (TimeSpan.FromTicks(1), 1L, false);
        yield return () => (Id, Id, true);
        yield return () => (Id, Guid.Empty, false);
        yield return () => (Id, Id.ToString(), false);
        yield return () => (new Uri("https://example.com/a"), new Uri("https://example.com/a"), true);
        yield return () => (new byte[] { 1, 2 }, new byte[] { 1, 2 }, true);
        yield return () => (new byte[] { 1, 2 }, new byte[] { 1 }, false);
        yield return () => ("a", null, false);
        yield return () => (null, null, false);
        yield return () => (PropertyValue.FromEncoded([1]), PropertyValue.FromEncoded([1]), false);
        yield return () => (new PropertyValue { Kind = PropertyValueKind.String }, new PropertyValue { Kind = PropertyValueKind.String }, false);
    }

    [Test]
    [MethodDataSource(nameof(PropertyValues))]
    public async Task Application_property_matches_only_an_equal_value_of_the_same_type(object? expected, object? actual, bool isMatch)
    {
        var rule = Rules.Compile(new CorrelationFilter { Properties = Rules.ToProperties([("Color", expected)]) });

        await Assert.That(rule.Evaluate(Rules.Message(("color", actual))).Outcome)
            .IsEqualTo(isMatch ? RuleOutcome.Match : RuleOutcome.NoMatch);
        await Assert.That(rule.Evaluate(Rules.Message()).Outcome).IsEqualTo(RuleOutcome.NoMatch);
    }

    [Test]
    public async Task Filter_without_a_condition_is_refused()
    {
        var expected = new BrokerError(BrokerErrorCode.InvalidArgument, "A correlation filter needs at least one condition.");
        var compiler = new RuleCompiler();

        await Assert.That(compiler.Compile(new RuleDescription("rule", new CorrelationFilter())).Error).IsEqualTo(expected);
        await Assert.That(compiler.Compile(new RuleDescription("rule", new CorrelationFilter { Properties = Rules.ToProperties([]) })).Error)
            .IsEqualTo(expected);
    }
}
