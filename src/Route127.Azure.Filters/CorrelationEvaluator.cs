using Route127.Azure.Broker;

namespace Route127.Azure.Filters;

/// <summary>Evaluates a correlation filter. Every condition must hold.</summary>
internal sealed class CorrelationEvaluator : IRuleEvaluator
{
    private readonly KeyValuePair<string, string>[] _system;
    private readonly KeyValuePair<string, PropertyValue>[] _user;

    private CorrelationEvaluator(KeyValuePair<string, string>[] system, KeyValuePair<string, PropertyValue>[] user)
    {
        _system = system;
        _user = user;
    }

    /// <summary>Creates the evaluator, or returns null when the filter has no condition.</summary>
    public static CorrelationEvaluator? Create(CorrelationFilter filter)
    {
        List<KeyValuePair<string, string>> system = [];
        Add(SystemProperties.CorrelationId, filter.CorrelationId);
        Add(SystemProperties.MessageId, filter.MessageId);
        Add(SystemProperties.To, filter.To);
        Add(SystemProperties.ReplyTo, filter.ReplyTo);
        Add(SystemProperties.Label, filter.Label);
        Add(SystemProperties.SessionId, filter.SessionId);
        Add(SystemProperties.ReplyToSessionId, filter.ReplyToSessionId);
        Add(SystemProperties.ContentType, filter.ContentType);
        KeyValuePair<string, PropertyValue>[] user = [.. filter.Properties ?? new Dictionary<string, PropertyValue>()];

        return system.Count + user.Length == 0 ? null : new CorrelationEvaluator([.. system], user);

        void Add(string name, string? value)
        {
            if (value is not null)
            {
                system.Add(new KeyValuePair<string, string>(name, value));
            }
        }
    }

    public RuleEvaluation Evaluate(IMessagePropertyReader message) => new(IsMatch(message) ? RuleOutcome.Match : RuleOutcome.NoMatch, null, null);

    private bool IsMatch(IMessagePropertyReader message)
    {
        // System properties come first, because they need no search in the application properties.
        foreach (var (name, expected) in _system)
        {
            if (!message.TryGetSystem(name, out var value)
                || value is not { Kind: PropertyValueKind.String, Reference: string actual }
                || !string.Equals(actual, expected, StringComparison.Ordinal))
            {
                return false;
            }
        }

        foreach (var (name, expected) in _user)
        {
            if (!message.TryGetUser(name, out var value) || !AreEqual(value, expected))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Compares integers of any width by value, and other values only with the same type.</summary>
    private static bool AreEqual(PropertyValue left, PropertyValue right)
    {
        if (SqlOperators.IsUnknown(left) || SqlOperators.IsUnknown(right))
        {
            return false;
        }

        if (left.Kind != right.Kind)
        {
            return SqlOperators.IsInteger(left) && SqlOperators.IsInteger(right) && left.Bits == right.Bits;
        }

        return left.Kind switch
        {
            PropertyValueKind.String or PropertyValueKind.Guid or PropertyValueKind.Uri =>
                string.Equals((string)left.Reference!, (string)right.Reference!, StringComparison.Ordinal),
            PropertyValueKind.Binary => ((byte[])left.Reference!).AsSpan().SequenceEqual((byte[])right.Reference!),
            PropertyValueKind.Double => SqlOperators.GetDouble(left) == SqlOperators.GetDouble(right),
            _ => left.Bits == right.Bits,
        };
    }
}
