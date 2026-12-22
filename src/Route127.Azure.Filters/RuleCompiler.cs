using System.Globalization;
using Route127.Azure.Broker;

namespace Route127.Azure.Filters;

/// <summary>Compiles the filters and SQL actions of rules.</summary>
/// <remarks>Thread-safe. The evaluators copy what they need, so a later change to a dictionary of the rule has no effect.</remarks>
public sealed class RuleCompiler : IRuleCompiler
{
    /// <inheritdoc/>
    public BrokerResult<IRuleEvaluator> Compile(RuleDescription rule)
    {
        ArgumentNullException.ThrowIfNull(rule);

        IRuleEvaluator? evaluator;
        switch (rule.Filter)
        {
            case TrueFilter:
                evaluator = new ConstantEvaluator(isMatch: true);
                break;
            case FalseFilter:
                evaluator = new ConstantEvaluator(isMatch: false);
                break;
            case SqlFilter filter:
                if (SqlParser.ParseFilter(filter.Expression, filter.Parameters, out var error) is not { } condition)
                {
                    return Refuse("filter", error);
                }

                evaluator = new SqlEvaluator(condition);
                break;
            case CorrelationFilter filter:
                evaluator = CorrelationEvaluator.Create(filter);
                if (evaluator is null)
                {
                    return Refuse("A correlation filter needs at least one condition.");
                }

                break;
            default:
                return Refuse("The type of the filter is not supported.");
        }

        if (rule.Action is { } action)
        {
            if (SqlParser.ParseAction(action.SqlExpression, action.Parameters, out var error) is not { } statements)
            {
                return Refuse("action", error);
            }

            evaluator = new ActionEvaluator(evaluator, statements);
        }

        return new BrokerResult<IRuleEvaluator>(default, evaluator);
    }

    private static BrokerResult<IRuleEvaluator> Refuse(string part, SqlSyntaxError error) =>
        Refuse($"Invalid {part} expression at position {error.Position.ToString(CultureInfo.InvariantCulture)}: {error.Reason}.");

    private static BrokerResult<IRuleEvaluator> Refuse(string detail) => new(new BrokerError(BrokerErrorCode.InvalidArgument, detail), null);
}
