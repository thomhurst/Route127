namespace Route127.Azure.Broker;

/// <summary>A rule of a subscription.</summary>
/// <param name="Description">The rule as clients see it.</param>
/// <param name="Evaluator">The compiled rule.</param>
internal sealed record StoredRule(RuleDescription Description, IRuleEvaluator Evaluator)
{
    /// <summary>
    /// Whether the rule matches every message and changes none, as the default rule does. It then needs no evaluation.
    /// </summary>
    public bool MatchesAll { get; } = Description is { Filter: TrueFilter, Action: null };
}

/// <summary>A subscription: the entity that stores its messages, and its rules.</summary>
internal sealed class Subscription(MessageEntity entity, StoredRule firstRule)
{
    // Sorted by name and never modified, only replaced, so that readers need no lock. Changes under the namespace lock.
    private volatile StoredRule[] _rules = [firstRule];

    public MessageEntity Entity { get; } = entity;

    public SubscriptionDescription Description => (SubscriptionDescription)Entity.Description;

    /// <summary>The rules at this moment, sorted by name.</summary>
    public ReadOnlySpan<StoredRule> Rules => _rules;

    public StoredRule? FindRule(string name)
    {
        var rules = _rules;
        var position = Find(rules, name);

        return position >= 0 ? rules[position] : null;
    }

    /// <summary>Adds a rule. There must be none with its name. Called under the namespace lock.</summary>
    public void AddRule(StoredRule rule)
    {
        var rules = _rules;
        var position = ~Find(rules, rule.Description.Name);
        _rules = [.. rules.AsSpan(0, position), rule, .. rules.AsSpan(position)];
    }

    /// <summary>Replaces the rule that has the same name. There must be one. Called under the namespace lock.</summary>
    public void ReplaceRule(StoredRule rule)
    {
        StoredRule[] rules = [.. _rules];
        rules[Find(rules, rule.Description.Name)] = rule;
        _rules = rules;
    }

    /// <summary>Removes a rule. There must be one with this name. Called under the namespace lock.</summary>
    public void RemoveRule(string name)
    {
        var rules = _rules;
        var position = Find(rules, name);
        _rules = [.. rules.AsSpan(0, position), .. rules.AsSpan(position + 1)];
    }

    private static int Find(ReadOnlySpan<StoredRule> rules, string name) => rules.BinarySearch(new RuleName(name));

    private readonly struct RuleName(string name) : IComparable<StoredRule>
    {
        public int CompareTo(StoredRule? other) => StringComparer.OrdinalIgnoreCase.Compare(name, other?.Description.Name);
    }
}
