namespace Route127.Azure.Broker;

/// <summary>
/// How many entities, rules and filters can exist. Without these limits, a client could make the broker grow for ever.
/// </summary>
/// <remarks>
/// The documented limits of the standard tier. There is none for the rules of one subscription, only for the filters of all
/// subscriptions of a topic. https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas
/// </remarks>
internal static class EntityLimits
{
    /// <summary>The number of queues and topics together.</summary>
    public const int EntitiesPerNamespace = 10_000;

    public const int SubscriptionsPerTopic = 2_000;

    /// <summary>The number of SQL filters, including those that match everything or nothing.</summary>
    public const int SqlFiltersPerTopic = 2_000;

    public const int CorrelationFiltersPerTopic = 100_000;
}
