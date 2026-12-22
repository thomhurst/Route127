using Route127.Azure.Broker;

namespace Route127.Testing;

/// <summary>Evaluates a rule with a delegate.</summary>
public sealed class FakeRuleEvaluator(Func<IMessagePropertyReader, RuleEvaluation> evaluate) : IRuleEvaluator
{
    /// <summary>Matches every message, with the given changes as the result of the action.</summary>
    public static FakeRuleEvaluator MatchAll(params PropertyChange[] changes) =>
        new(_ => new RuleEvaluation(RuleOutcome.Match, changes.Length == 0 ? null : changes, null));

    public static FakeRuleEvaluator MatchNone() => new(_ => new RuleEvaluation(RuleOutcome.NoMatch, null, null));

    /// <summary>Matches the messages for which the delegate returns true.</summary>
    public static FakeRuleEvaluator MatchWhen(Func<IMessagePropertyReader, bool> predicate) =>
        new(message => new RuleEvaluation(predicate(message) ? RuleOutcome.Match : RuleOutcome.NoMatch, null, null));

    /// <summary>Fails for every message.</summary>
    public static FakeRuleEvaluator Failing(string error, bool actionFailed = false) =>
        new(_ => new RuleEvaluation(RuleOutcome.Error, null, error, actionFailed));

    public RuleEvaluation Evaluate(IMessagePropertyReader message) => evaluate(message);
}

/// <summary>
/// Compiles rules with a delegate. Without one, <see cref="TrueFilter"/> matches all, <see cref="FalseFilter"/> matches none and
/// every other filter is <see cref="BrokerErrorCode.NotSupported"/>. Actions are ignored.
/// </summary>
public sealed class FakeRuleCompiler(Func<RuleDescription, BrokerResult<IRuleEvaluator>>? compile = null) : IRuleCompiler
{
    private readonly Recording<RuleDescription> _compiled = new();

    /// <summary>The rules that were passed to <see cref="Compile"/>, including those that failed.</summary>
    public IReadOnlyList<RuleDescription> Compiled => _compiled.ToSnapshot();

    /// <summary>Returns the same evaluator for every rule.</summary>
    public static FakeRuleCompiler Returning(IRuleEvaluator evaluator) => new(_ => new BrokerResult<IRuleEvaluator>(default, evaluator));

    /// <summary>Rejects every rule.</summary>
    public static FakeRuleCompiler Failing(BrokerError error) => new(_ => new BrokerResult<IRuleEvaluator>(error, null));

    public BrokerResult<IRuleEvaluator> Compile(RuleDescription rule)
    {
        _compiled.Add(rule);

        return compile is not null ? compile(rule) : CompileConstantFilter(rule.Filter);
    }

    private static BrokerResult<IRuleEvaluator> CompileConstantFilter(RuleFilter filter) => filter switch
    {
        TrueFilter => new BrokerResult<IRuleEvaluator>(default, FakeRuleEvaluator.MatchAll()),
        FalseFilter => new BrokerResult<IRuleEvaluator>(default, FakeRuleEvaluator.MatchNone()),
        _ => new BrokerResult<IRuleEvaluator>(
            new BrokerError(BrokerErrorCode.NotSupported, $"{nameof(FakeRuleCompiler)} needs a delegate for {filter.GetType().Name}."), null),
    };
}
