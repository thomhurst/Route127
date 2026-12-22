namespace Route127.Azure.Broker;

/// <summary>Where a request came from. A few limits differ.</summary>
public enum EntityOrigin : byte
{
    /// <summary>The management API.</summary>
    Management,

    /// <summary>The configuration file.</summary>
    Configuration,
}

/// <summary>
/// The settings that all entities have. In a request, null means "not supplied", and <see cref="INamespaceManager"/> fills the
/// default. Results have every value set, except settings that are off when null. Immutable, so any thread can read it.
/// </summary>
/// <param name="Name">The name of the entity.</param>
public abstract record EntityDescription(string Name)
{
    /// <summary>Where the request came from.</summary>
    public EntityOrigin Origin { get; init; }

    /// <summary>The time-to-live of messages that set none, and the longest that a message can have.</summary>
    public TimeSpan? DefaultMessageTimeToLive { get; init; }

    /// <summary>How long the entity can be idle before it is deleted.</summary>
    public TimeSpan? AutoDeleteOnIdle { get; init; }

    /// <summary>Whether the service may batch its storage operations. Stored and returned.</summary>
    public bool? EnableBatchedOperations { get; init; }

    /// <summary><c>Active</c>, <c>Disabled</c>, <c>SendDisabled</c> or <c>ReceiveDisabled</c>.</summary>
    public string? Status { get; init; }

    /// <summary>Text of the user. Stored and returned.</summary>
    public string? UserMetadata { get; init; }

    /// <summary>The access rules. Only for queues and topics.</summary>
    public IReadOnlyList<AuthorizationRule>? AuthorizationRules { get; init; }
}

/// <summary>An access rule of a queue or topic.</summary>
/// <param name="KeyName">The name of the rule.</param>
/// <param name="PrimaryKey">The first key.</param>
/// <param name="SecondaryKey">The second key.</param>
/// <param name="Rights">What the keys allow, for example <c>Send</c>.</param>
public sealed record AuthorizationRule(string KeyName, string PrimaryKey, string SecondaryKey, IReadOnlyList<string> Rights);

/// <summary>The settings of entities that messages can be received from.</summary>
/// <param name="Name">The name of the entity.</param>
public abstract record ReceivableDescription(string Name) : EntityDescription(Name)
{
    /// <summary>How long a message or session stays locked.</summary>
    public TimeSpan? LockDuration { get; init; }

    /// <summary>The number of failed deliveries after which a message is dead-lettered.</summary>
    public int? MaxDeliveryCount { get; init; }

    /// <summary>Whether every message must belong to a session.</summary>
    public bool? RequiresSession { get; init; }

    /// <summary>Whether expired messages are dead-lettered instead of removed.</summary>
    public bool? DeadLetteringOnMessageExpiration { get; init; }

    /// <summary>The entity that messages are forwarded to, or null for none.</summary>
    public string? ForwardTo { get; init; }

    /// <summary>The entity that dead-lettered messages are forwarded to, or null for none.</summary>
    public string? ForwardDeadLetteredMessagesTo { get; init; }
}

/// <summary>A queue.</summary>
/// <param name="Name">The name of the queue.</param>
public sealed record QueueDescription(string Name) : ReceivableDescription(Name)
{
    /// <summary>The size limit of the queue in megabytes.</summary>
    public long? MaxSizeInMegabytes { get; init; }

    /// <summary>The size limit of one message in kilobytes.</summary>
    public long? MaxMessageSizeInKilobytes { get; init; }

    /// <summary>Whether a repeated message id is dropped.</summary>
    public bool? RequiresDuplicateDetection { get; init; }

    /// <summary>How long a message id is remembered.</summary>
    public TimeSpan? DuplicateDetectionHistoryTimeWindow { get; init; }

    /// <summary>Whether the queue is partitioned.</summary>
    public bool? EnablePartitioning { get; init; }
}

/// <summary>A topic.</summary>
/// <param name="Name">The name of the topic.</param>
public sealed record TopicDescription(string Name) : EntityDescription(Name)
{
    /// <summary>The size limit of the topic in megabytes.</summary>
    public long? MaxSizeInMegabytes { get; init; }

    /// <summary>The size limit of one message in kilobytes.</summary>
    public long? MaxMessageSizeInKilobytes { get; init; }

    /// <summary>Whether a repeated message id is dropped.</summary>
    public bool? RequiresDuplicateDetection { get; init; }

    /// <summary>How long a message id is remembered.</summary>
    public TimeSpan? DuplicateDetectionHistoryTimeWindow { get; init; }

    /// <summary>Whether the topic is partitioned.</summary>
    public bool? EnablePartitioning { get; init; }

    /// <summary>Whether the topic keeps the order of messages.</summary>
    public bool? SupportOrdering { get; init; }
}

/// <summary>A subscription of a topic.</summary>
/// <param name="TopicName">The name of the topic.</param>
/// <param name="Name">The name of the subscription.</param>
public sealed record SubscriptionDescription(string TopicName, string Name) : ReceivableDescription(Name)
{
    /// <summary>Whether a message is dead-lettered when a filter cannot be evaluated.</summary>
    public bool? DeadLetteringOnFilterEvaluationExceptions { get; init; }
}

/// <summary>The condition of a rule. Immutable, so any thread can read it.</summary>
public abstract record RuleFilter;

/// <summary>Matches every message.</summary>
public sealed record TrueFilter : RuleFilter;

/// <summary>Matches no message.</summary>
public sealed record FalseFilter : RuleFilter;

/// <summary>Matches messages for which a SQL expression is true.</summary>
/// <param name="Expression">The expression.</param>
/// <param name="Parameters">The values of the parameters in the expression, or null.</param>
public sealed record SqlFilter(string Expression, IReadOnlyDictionary<string, PropertyValue>? Parameters = null) : RuleFilter;

/// <summary>Matches messages that have all of the given values. Null means that the value is not compared.</summary>
public sealed record CorrelationFilter : RuleFilter
{
    /// <summary>The correlation id.</summary>
    public string? CorrelationId { get; init; }

    /// <summary>The message id.</summary>
    public string? MessageId { get; init; }

    /// <summary>The address that the message is sent to.</summary>
    public string? To { get; init; }

    /// <summary>The address for replies.</summary>
    public string? ReplyTo { get; init; }

    /// <summary>The label, which newer clients call the subject.</summary>
    public string? Label { get; init; }

    /// <summary>The session id.</summary>
    public string? SessionId { get; init; }

    /// <summary>The session id for replies.</summary>
    public string? ReplyToSessionId { get; init; }

    /// <summary>The content type.</summary>
    public string? ContentType { get; init; }

    /// <summary>The application properties.</summary>
    public IReadOnlyDictionary<string, PropertyValue>? Properties { get; init; }
}

/// <summary>Changes the messages that a rule matches.</summary>
/// <param name="SqlExpression">The statements that set and remove properties.</param>
/// <param name="Parameters">The values of the parameters in the statements, or null.</param>
public sealed record RuleAction(string SqlExpression, IReadOnlyDictionary<string, PropertyValue>? Parameters = null);

/// <summary>A rule of a subscription.</summary>
/// <param name="Name">The name of the rule.</param>
/// <param name="Filter">Which messages match.</param>
/// <param name="Action">What to change in a matching message, or null.</param>
public sealed record RuleDescription(string Name, RuleFilter Filter, RuleAction? Action = null)
{
    /// <summary>When the rule was created. Set by the broker.</summary>
    public DateTimeOffset CreatedAt { get; init; }
}
