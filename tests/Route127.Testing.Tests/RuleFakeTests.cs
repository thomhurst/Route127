using Route127.Azure.Broker;

namespace Route127.Testing.Tests;

public class RuleFakeTests
{
    private static readonly FakeMessagePropertyReader Red = new(new Dictionary<string, PropertyValue> { ["Color"] = PropertyValue.FromString("red") });

    [Test]
    public async Task Evaluators_match_all_none_by_delegate_or_fail()
    {
        var change = new PropertyChange("Size", false, false, PropertyValue.FromInt32(1));
        var byColor = FakeRuleEvaluator.MatchWhen(message => message.TryGetUser("Color", out var color) && color == PropertyValue.FromString("red"));

        await Assert.That(FakeRuleEvaluator.MatchAll().Evaluate(Red)).IsEqualTo(new RuleEvaluation(RuleOutcome.Match, null, null));
        await Assert.That(FakeRuleEvaluator.MatchAll(change).Evaluate(Red).Changes!.Single()).IsEqualTo(change);
        await Assert.That(FakeRuleEvaluator.MatchNone().Evaluate(Red).Outcome).IsEqualTo(RuleOutcome.NoMatch);
        await Assert.That(byColor.Evaluate(Red).Outcome).IsEqualTo(RuleOutcome.Match);
        await Assert.That(byColor.Evaluate(new FakeMessagePropertyReader()).Outcome).IsEqualTo(RuleOutcome.NoMatch);
        await Assert.That(FakeRuleEvaluator.Failing("reason", actionFailed: true).Evaluate(Red))
            .IsEqualTo(new RuleEvaluation(RuleOutcome.Error, null, "reason", ActionFailed: true));
    }

    [Test]
    public async Task Compiler_understands_only_constant_filters_by_default()
    {
        var compiler = new FakeRuleCompiler();

        await Assert.That(compiler.Compile(new("all", new TrueFilter())).Value!.Evaluate(Red).Outcome).IsEqualTo(RuleOutcome.Match);
        await Assert.That(compiler.Compile(new("none", new FalseFilter())).Value!.Evaluate(Red).Outcome).IsEqualTo(RuleOutcome.NoMatch);
        await Assert.That(compiler.Compile(new("sql", new SqlFilter("1=1"))).Error.Code).IsEqualTo(BrokerErrorCode.NotSupported);
        await Assert.That(compiler.Compiled.Select(rule => rule.Name)).IsEquivalentTo(["all", "none", "sql"]);
    }

    [Test]
    public async Task Compiler_returns_the_given_evaluator_or_error()
    {
        var evaluator = FakeRuleEvaluator.MatchNone();
        var error = new BrokerError(BrokerErrorCode.InvalidArgument, "reason");
        var rule = new RuleDescription("sql", new SqlFilter("1=1"));

        await Assert.That(FakeRuleCompiler.Returning(evaluator).Compile(rule).Value).IsSameReferenceAs(evaluator);
        await Assert.That(FakeRuleCompiler.Failing(error).Compile(rule).Error).IsEqualTo(error);
    }

    [Test]
    public async Task Reader_finds_names_without_regard_to_case_and_keeps_scopes_apart()
    {
        var reader = new FakeMessagePropertyReader(
            new Dictionary<string, PropertyValue> { ["Empty"] = default },
            new Dictionary<string, PropertyValue> { ["Label"] = PropertyValue.FromString("a") });

        await Assert.That(reader.TryGetSystem("label", out var label)).IsTrue();
        await Assert.That(label).IsEqualTo(PropertyValue.FromString("a"));
        await Assert.That(reader.TryGetUser("Label", out _)).IsFalse();
        await Assert.That(reader.TryGetUser("empty", out var empty)).IsTrue();
        await Assert.That(empty.Kind).IsEqualTo(PropertyValueKind.Null);
    }

    [Test]
    public async Task Rewriter_changes_a_new_message_and_not_the_original()
    {
        var properties = new FakeMessagePropertyReaderFactory();
        var rewriter = new FakeMessageRewriter(properties);
        var original = properties.SetProperties(TestMessages.CreateText(), Red);

        var result = rewriter.Apply(original,
        [
            new PropertyChange("color", IsSystem: false, IsRemoval: true, default),
            new PropertyChange("Size", IsSystem: false, IsRemoval: false, PropertyValue.FromInt32(1)),
            new PropertyChange("Label", IsSystem: true, IsRemoval: false, PropertyValue.FromString("new")),
        ]).Value!;

        await Assert.That(result).IsNotSameReferenceAs(original);
        await Assert.That(result.Bytes).IsEqualTo(original.Bytes);
        await Assert.That(properties.Create(original).TryGetUser("Color", out _)).IsTrue();
        await Assert.That(properties.Create(result).TryGetUser("Color", out _)).IsFalse();
        await Assert.That(properties.Create(result).TryGetUser("Size", out _)).IsTrue();
        await Assert.That(properties.Create(result).TryGetSystem("Label", out _)).IsTrue();
        await Assert.That(rewriter.Rewrites.Single().Changes.Count).IsEqualTo(3);
    }

    [Test]
    public async Task Test_message_sections_cover_the_bytes_in_order()
    {
        var message = TestMessages.Create(header: [1], properties: [2, 3], body: [4, 5, 6], footer: [7]);
        var sections = message.Sections;

        await Assert.That(message.Bytes.ToArray()).IsEquivalentTo(new byte[] { 1, 2, 3, 4, 5, 6, 7 });
        await Assert.That(sections.Header).IsEqualTo(new SectionRange(0, 1));
        await Assert.That(sections.MessageAnnotations.Length).IsEqualTo(0);
        await Assert.That(sections.Properties).IsEqualTo(new SectionRange(1, 2));
        await Assert.That(sections.ApplicationProperties.Length).IsEqualTo(0);
        await Assert.That(TestMessages.GetSection(message, sections.Body).ToArray()).IsEquivalentTo(new byte[] { 4, 5, 6 });
        await Assert.That(sections.Footer).IsEqualTo(new SectionRange(6, 1));
    }
}
