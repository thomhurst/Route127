using System.Globalization;
using Route127.Azure.Broker;

namespace Route127.Azure.Filters;

/// <summary>Compiles the SQL, correlation, true and false filters of rules.</summary>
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
                    var position = error.Position.ToString(CultureInfo.InvariantCulture);

                    return Refuse($"Invalid filter expression at position {position}: {error.Reason}.");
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

        return new BrokerResult<IRuleEvaluator>(default, rule.Action is null ? evaluator : new UnsupportedActionEvaluator(evaluator));
    }

    private static BrokerResult<IRuleEvaluator> Refuse(string detail) => new(new BrokerError(BrokerErrorCode.InvalidArgument, detail), null);
}
