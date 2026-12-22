using Route127.Azure.Broker;

namespace Route127.Azure.Filters;

/// <summary>Evaluates a SQL filter.</summary>
internal sealed class SqlEvaluator(ConditionNode condition) : IRuleEvaluator
{
    public RuleEvaluation Evaluate(IMessagePropertyReader message)
    {
        var context = new SqlContext(message);

        return condition.Evaluate(ref context) switch
        {
            SqlTruth.True => new RuleEvaluation(RuleOutcome.Match, null, null),
            SqlTruth.Error => new RuleEvaluation(RuleOutcome.Error, null, context.Error),
            _ => new RuleEvaluation(RuleOutcome.NoMatch, null, null),
        };
    }
}
