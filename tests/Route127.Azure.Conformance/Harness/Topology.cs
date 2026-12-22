using System.Runtime.CompilerServices;
using Azure.Messaging.ServiceBus.Administration;

namespace Route127.Azure.Conformance.Harness;

/// <summary>
/// Queues and topics that belong together. All names are local to the topology: an <see cref="EntityScope"/> translates
/// them to the names in the broker. The defaults are those of the management API, not those of <c>Config.json</c>.
/// </summary>
/// <param name="name">Filled in by the compiler with the name of the member in <see cref="Topologies"/>.</param>
public sealed class Topology([CallerMemberName] string name = "")
{
    public string Name { get; } = name;

    /// <summary>How many tests can use the topology in one run. Each case of a data-driven test counts.</summary>
    public int Copies { get; init; } = 32;

    public IReadOnlyList<QueueDefinition> Queues { get; init; } = [];

    public IReadOnlyList<TopicDefinition> Topics { get; init; } = [];
}

/// <summary>Options that queues, topics and subscriptions share.</summary>
public abstract record EntityDefinition(string Name)
{
    public TimeSpan DefaultMessageTimeToLive { get; init; } = TimeSpan.MaxValue;

    /// <summary><see langword="null"/> means the default of the service. <c>Config.json</c> cannot express another value.</summary>
    public TimeSpan? AutoDeleteOnIdle { get; init; }

    /// <inheritdoc cref="AutoDeleteOnIdle"/>
    public EntityStatus? Status { get; init; }

    /// <inheritdoc cref="AutoDeleteOnIdle"/>
    public string? UserMetadata { get; init; }
}

public sealed record QueueDefinition(string Name) : EntityDefinition(Name)
{
    public TimeSpan LockDuration { get; init; } = TimeSpan.FromMinutes(1);

    public int MaxDeliveryCount { get; init; } = 10;

    public bool RequiresSession { get; init; }

    public bool DeadLetteringOnMessageExpiration { get; init; }

    /// <summary>The local name of a queue or topic in the same topology.</summary>
    public string? ForwardTo { get; init; }

    /// <inheritdoc cref="ForwardTo"/>
    public string? ForwardDeadLetteredMessagesTo { get; init; }

    public bool RequiresDuplicateDetection { get; init; }

    public TimeSpan DuplicateDetectionHistoryTimeWindow { get; init; } = TimeSpan.FromMinutes(1);

    /// <inheritdoc cref="EntityDefinition.AutoDeleteOnIdle"/>
    public long? MaxSizeInMegabytes { get; init; }

    /// <inheritdoc cref="EntityDefinition.AutoDeleteOnIdle"/>
    public IReadOnlyList<AuthorizationRule>? AuthorizationRules { get; init; }
}

public sealed record TopicDefinition(string Name) : EntityDefinition(Name)
{
    public IReadOnlyList<SubscriptionDefinition> Subscriptions { get; init; } = [];

    public bool RequiresDuplicateDetection { get; init; }

    public TimeSpan DuplicateDetectionHistoryTimeWindow { get; init; } = TimeSpan.FromMinutes(1);

    /// <inheritdoc cref="EntityDefinition.AutoDeleteOnIdle"/>
    public long? MaxSizeInMegabytes { get; init; }

    /// <inheritdoc cref="EntityDefinition.AutoDeleteOnIdle"/>
    public IReadOnlyList<AuthorizationRule>? AuthorizationRules { get; init; }
}

/// <summary>A subscription. It keeps its name in the broker, because the name of its topic is already unique.</summary>
public sealed record SubscriptionDefinition(string Name) : EntityDefinition(Name)
{
    public TimeSpan LockDuration { get; init; } = TimeSpan.FromMinutes(1);

    public int MaxDeliveryCount { get; init; } = 10;

    public bool RequiresSession { get; init; }

    public bool DeadLetteringOnMessageExpiration { get; init; }

    /// <inheritdoc cref="QueueDefinition.ForwardTo"/>
    public string? ForwardTo { get; init; }

    /// <inheritdoc cref="QueueDefinition.ForwardTo"/>
    public string? ForwardDeadLetteredMessagesTo { get; init; }

    /// <inheritdoc cref="EntityDefinition.AutoDeleteOnIdle"/>
    public bool? DeadLetteringOnFilterEvaluationExceptions { get; init; }

    /// <summary>Without rules, the subscription gets the default rule, which matches every message.</summary>
    public IReadOnlyList<RuleDefinition> Rules { get; init; } = [];
}

public sealed record RuleDefinition(string Name, RuleFilter Filter, RuleAction? Action = null);
