using Route127.Azure.Broker;

namespace Route127.Azure;

/// <summary>The settings and rules of a subscription. Null means the default of Azure Service Bus.</summary>
public sealed class SubscriptionOptions
{
    private readonly List<RuleDescription> _rules = [];

    internal SubscriptionOptions()
    {
    }

    /// <summary>How long a message or session stays locked, at most 5 minutes. The default is 1 minute.</summary>
    public TimeSpan? LockDuration { get; set; }

    /// <summary>The number of deliveries after which a message is dead-lettered. The default is 10.</summary>
    public int? MaxDeliveryCount { get; set; }

    /// <summary>Whether every message must belong to a session.</summary>
    public bool RequiresSession { get; set; }

    /// <summary>
    /// The time-to-live of messages that set none, and the longest that a message can have. By default, messages do not expire.
    /// </summary>
    public TimeSpan? DefaultMessageTimeToLive { get; set; }

    /// <summary>Whether expired messages are dead-lettered instead of removed.</summary>
    public bool DeadLetteringOnMessageExpiration { get; set; }

    /// <summary>Whether a message is dead-lettered when a filter cannot be evaluated. The default is true.</summary>
    public bool DeadLetteringOnFilterEvaluationExceptions { get; set; } = true;

    /// <summary>The queue or topic that messages are forwarded to. It must exist or be added too. The default is none.</summary>
    public string? ForwardTo { get; set; }

    /// <summary>The queue or topic that dead-lettered messages are forwarded to. It must exist or be added too. The default is none.</summary>
    public string? ForwardDeadLetteredMessagesTo { get; set; }

    /// <summary>How long the subscription can be idle before it is deleted, at least 5 minutes. By default, it is never deleted.</summary>
    public TimeSpan? AutoDeleteOnIdle { get; set; }

    internal IReadOnlyList<RuleDescription> Rules => _rules;

    /// <summary>Adds a rule with a SQL filter. The first rule replaces the one that matches every message.</summary>
    /// <param name="name">The name of the rule.</param>
    /// <param name="filter">The SQL expression that a message must match.</param>
    /// <param name="action">The SQL statements that change a matching message, or null for none.</param>
    /// <returns>These options.</returns>
    public SubscriptionOptions AddSqlRule(string name, string filter, string? action = null)
    {
        ArgumentNullException.ThrowIfNull(filter);

        return AddRule(name, new SqlFilter(filter), action);
    }

    /// <summary>Adds a rule with a correlation filter. The first rule replaces the one that matches every message.</summary>
    /// <param name="name">The name of the rule.</param>
    /// <param name="configure">Sets the values that a message must have.</param>
    /// <param name="action">The SQL statements that change a matching message, or null for none.</param>
    /// <returns>These options.</returns>
    public SubscriptionOptions AddCorrelationRule(string name, Action<CorrelationRuleOptions> configure, string? action = null)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var filter = new CorrelationRuleOptions();
        configure(filter);

        return AddRule(name, filter.ToFilter(), action);
    }

    internal SubscriptionDescription ToDescription(string topicName, string name) => new(topicName, name)
    {
        LockDuration = LockDuration,
        MaxDeliveryCount = MaxDeliveryCount,
        RequiresSession = RequiresSession,
        DefaultMessageTimeToLive = DefaultMessageTimeToLive,
        DeadLetteringOnMessageExpiration = DeadLetteringOnMessageExpiration,
        DeadLetteringOnFilterEvaluationExceptions = DeadLetteringOnFilterEvaluationExceptions,
        ForwardTo = ForwardTo,
        ForwardDeadLetteredMessagesTo = ForwardDeadLetteredMessagesTo,
        AutoDeleteOnIdle = AutoDeleteOnIdle,
    };

    private SubscriptionOptions AddRule(string name, RuleFilter filter, string? action)
    {
        ArgumentNullException.ThrowIfNull(name);
        _rules.Add(new RuleDescription(name, filter, action is null ? null : new RuleAction(action)));

        return this;
    }
}
