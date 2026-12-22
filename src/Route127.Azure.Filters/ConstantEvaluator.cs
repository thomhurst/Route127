using Route127.Azure.Broker;

namespace Route127.Azure.Filters;

/// <summary>Evaluates the filters that match every message, or none.</summary>
internal sealed class ConstantEvaluator(bool isMatch) : IRuleEvaluator
{
    public RuleEvaluation Evaluate(IMessagePropertyReader message) => new(isMatch ? RuleOutcome.Match : RuleOutcome.NoMatch, null, null);
}
