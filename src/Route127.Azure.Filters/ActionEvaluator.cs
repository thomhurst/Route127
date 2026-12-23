using Route127.Azure.Broker;

namespace Route127.Azure.Filters;

/// <summary>Evaluates a filter, and then runs the statements of the action when the filter matches.</summary>
internal sealed class ActionEvaluator(IRuleEvaluator filter, ActionStatement[] statements) : IRuleEvaluator
{
    public RuleEvaluation Evaluate(IMessagePropertyReader message)
    {
        var result = filter.Evaluate(message);
        if (result.Outcome != RuleOutcome.Match)
        {
            return result;
        }

        // Statements read through the changes, so that each one sees what the earlier ones did.
        var changes = new ActionChanges(message, statements.Length);
        var context = new SqlContext(changes);
        foreach (var statement in statements)
        {
            statement.Run(changes, ref context);
            if (context.HasFailed)
            {
                return new RuleEvaluation(RuleOutcome.Error, null, context.Error, ActionFailed: true);
            }
        }

        return new RuleEvaluation(RuleOutcome.Match, changes.Changes, null);
    }
}
