using Route127.Azure.Broker;
using Route127.Testing;

namespace Route127.Azure.Filters.Tests;

public class RuleCompilerTests
{
    [Test]
    public async Task True_and_false_filters_match_everything_or_nothing()
    {
        await Assert.That(Rules.Compile(new TrueFilter()).Evaluate(Rules.Message())).IsEqualTo(new RuleEvaluation(RuleOutcome.Match, null, null));
        await Assert.That(Rules.Compile(new FalseFilter()).Evaluate(Rules.Message())).IsEqualTo(new RuleEvaluation(RuleOutcome.NoMatch, null, null));
    }

    [Test]
    public async Task Sql_filter_reports_each_outcome()
    {
        await Assert.That(Rules.Compile("1 = 1").Evaluate(Rules.Message())).IsEqualTo(new RuleEvaluation(RuleOutcome.Match, null, null));
        await Assert.That(Rules.Compile("1 = 2").Evaluate(Rules.Message())).IsEqualTo(new RuleEvaluation(RuleOutcome.NoMatch, null, null));
        await Assert.That(Rules.Compile("a = 2").Evaluate(Rules.Message())).IsEqualTo(new RuleEvaluation(RuleOutcome.NoMatch, null, null));
        await Assert.That(Rules.Compile("1 / 0 = 2").Evaluate(Rules.Message()))
            .IsEqualTo(new RuleEvaluation(RuleOutcome.Error, null, "An integer was divided by zero."));
        await Assert.That(Rules.Compile("sys.Colour = 2").Evaluate(Rules.Message()))
            .IsEqualTo(new RuleEvaluation(RuleOutcome.Error, null, "The system property 'sys.Colour' does not exist."));
    }

    [Test]
    public async Task Unknown_type_of_filter_is_refused()
    {
        await Assert.That(new RuleCompiler().Compile(new RuleDescription("rule", new OtherFilter())).Error.Code)
            .IsEqualTo(BrokerErrorCode.InvalidArgument);
    }

    [Test]
    public async Task Action_runs_only_for_messages_that_match_any_type_of_filter()
    {
        var action = new RuleAction("SET a = 1");
        var red = Rules.Message(("Color", "red"));
        RuleFilter[] matching =
            [new TrueFilter(), new SqlFilter("Color = 'red'"), new CorrelationFilter { Properties = Rules.ToProperties([("Color", "red")]) }];
        RuleFilter[] others =
            [new FalseFilter(), new SqlFilter("Color = 'blue'"), new CorrelationFilter { Properties = Rules.ToProperties([("Color", "blue")]) }];

        foreach (var filter in matching)
        {
            var result = Rules.Compile(filter, action).Evaluate(red);
            await Assert.That(result.Outcome).IsEqualTo(RuleOutcome.Match);
            await Assert.That(result.Changes!.Single()).IsEqualTo(new PropertyChange("a", IsSystem: false, IsRemoval: false, PropertyValue.FromInt64(1)));
        }

        foreach (var filter in others)
        {
            await Assert.That(Rules.Compile(filter, action).Evaluate(red)).IsEqualTo(new RuleEvaluation(RuleOutcome.NoMatch, null, null));
        }
    }

    [Test]
    public async Task Error_says_whether_the_filter_or_the_action_failed()
    {
        var filter = Rules.Compile(new SqlFilter("1 / 0 = 1"), new RuleAction("SET a = 1")).Evaluate(Rules.Message());
        var action = Rules.Compile(new TrueFilter(), new RuleAction("SET a = 1; SET b = 1 / 0")).Evaluate(Rules.Message());

        await Assert.That(filter).IsEqualTo(new RuleEvaluation(RuleOutcome.Error, null, "An integer was divided by zero."));
        await Assert.That(action).IsEqualTo(new RuleEvaluation(RuleOutcome.Error, null, "An integer was divided by zero.", ActionFailed: true));
    }

    [Test]
    [Arguments("Quantity = 10")]
    [Arguments("Quantity * 2 + 1 >= 20.5")]
    [Arguments("Urgent = TRUE AND NOT Quantity IN (1, 2, 3)")]
    [Arguments("Color = 'red' AND Color LIKE 'r%' AND Color LIKE '_e%d'")]
    [Arguments("Color LIKE Pattern AND Color LIKE Escaped ESCAPE [Escape]")]
    public async Task Evaluation_allocates_nothing(string expression)
    {
        var message = Rules.Message(
            ("Quantity", 10), ("Urgent", true), ("Color", "red"), ("Pattern", "_e%"), ("Escaped", "%ed"), ("Escape", "!"));
        var allocated = Measure(Rules.Compile(expression), message);

        await Assert.That(allocated).IsEqualTo(0);
    }

    [Test]
    public async Task Correlation_filter_allocates_nothing()
    {
        var rule = Rules.Compile(new CorrelationFilter { Label = "a", Properties = Rules.ToProperties([("Quantity", 10)]) });
        var message = new FakeMessagePropertyReader(Rules.ToProperties([("Quantity", 10)]), Rules.ToProperties([("Label", "a")]));

        await Assert.That(Measure(rule, message)).IsEqualTo(0);
    }

    [Test]
    public async Task One_evaluator_can_be_used_by_several_threads()
    {
        var rule = Rules.Compile("Quantity % 2 = 0 AND Code LIKE Pattern AND 100 / Quantity > 0");
        var wrong = 0;

        Parallel.For(0, 20_000, new ParallelOptions { MaxDegreeOfParallelism = 8 }, i =>
        {
            var quantity = i % 5;
            var expected = quantity switch
            {
                0 => RuleOutcome.Error,
                2 or 4 => RuleOutcome.Match,
                _ => RuleOutcome.NoMatch,
            };
            if (rule.Evaluate(Rules.Message(("Quantity", quantity), ("Code", $"a{i}"), ("Pattern", $"_{i}"))).Outcome != expected)
            {
                Interlocked.Increment(ref wrong);
            }
        });

        await Assert.That(wrong).IsEqualTo(0);
    }

    private static long Measure(IRuleEvaluator rule, FakeMessagePropertyReader message)
    {
        // The first evaluations can allocate for the runtime itself.
        for (var i = 0; i < 100; i++)
        {
            rule.Evaluate(message);
        }

        var matches = 0;
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 1_000; i++)
        {
            matches += rule.Evaluate(message).Outcome == RuleOutcome.Match ? 1 : 0;
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        return matches == 1_000 ? allocated : throw new InvalidOperationException("The rule should match.");
    }

    private sealed record OtherFilter : RuleFilter;
}
