using Route127.Azure.Broker;

namespace Route127.Azure.Filters;

/// <summary>
/// Evaluates a rule with an action until actions are implemented (https://github.com/thomhurst/Route127/issues/31). It reports an
/// error for a message that the filter matches, so that the action is never lost silently.
/// </summary>
internal sealed class UnsupportedActionEvaluator(IRuleEvaluator filter) : IRuleEvaluator
{
    public RuleEvaluation Evaluate(IMessagePropertyReader message)
    {
        var result = filter.Evaluate(message);

        return result.Outcome == RuleOutcome.Match
            ? new RuleEvaluation(RuleOutcome.Error, null, "SQL rule actions are not implemented yet.", ActionFailed: true)
            : result;
    }
}
