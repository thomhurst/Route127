namespace Route127.Azure.Broker;

/// <summary>
/// Creates, changes and describes the entities of a namespace. Called by the management API, the configuration loader and the
/// protocol layer.
/// </summary>
/// <remarks>
/// Every member is thread-safe and does not block. The namespace lock comes first in the lock order, so do not call a member
/// while holding any other broker lock. Consumers of a deleted or disabled entity are told through
/// <see cref="IDeliverySink.OnClosed"/>, after the locks are released. Names are compared without regard to case.
/// <para>
/// In a request, null means "not supplied". This manager validates it and fills the default. Results have every value set.
/// Returned lists are snapshots in a stable order, so that <c>skip</c> and <c>top</c> can page through them.
/// </para>
/// </remarks>
public interface INamespaceManager
{
    /// <summary>Creates a queue and returns it with every value set. Called on any thread.</summary>
    BrokerResult<QueueDescription> CreateQueue(QueueDescription queue);

    /// <summary>Changes a queue and returns it with every value set. Called on any thread.</summary>
    BrokerResult<QueueDescription> UpdateQueue(QueueDescription queue);

    /// <summary>Creates a topic and returns it with every value set. Called on any thread.</summary>
    BrokerResult<TopicDescription> CreateTopic(TopicDescription topic);

    /// <summary>Changes a topic and returns it with every value set. Called on any thread.</summary>
    BrokerResult<TopicDescription> UpdateTopic(TopicDescription topic);

    /// <summary>Creates a subscription with its first rule, in one step. Called on any thread.</summary>
    /// <param name="subscription">The subscription.</param>
    /// <param name="defaultRule">The first rule, or null for the usual rule that matches every message.</param>
    BrokerResult<SubscriptionDescription> CreateSubscription(SubscriptionDescription subscription, RuleDescription? defaultRule);

    /// <summary>Changes a subscription and returns it with every value set. Called on any thread.</summary>
    BrokerResult<SubscriptionDescription> UpdateSubscription(SubscriptionDescription subscription);

    /// <summary>Adds a rule to a subscription. Called on any thread.</summary>
    BrokerError CreateRule(string topic, string subscription, RuleDescription rule);

    /// <summary>Replaces a rule of a subscription. Called on any thread.</summary>
    BrokerError UpdateRule(string topic, string subscription, RuleDescription rule);

    /// <summary>Deletes a queue and its messages. Called on any thread.</summary>
    BrokerError DeleteQueue(string name);

    /// <summary>Deletes a topic and its subscriptions. Called on any thread.</summary>
    BrokerError DeleteTopic(string name);

    /// <summary>Deletes a subscription and its messages. Called on any thread.</summary>
    BrokerError DeleteSubscription(string topic, string subscription);

    /// <summary>Deletes a rule. Called on any thread.</summary>
    BrokerError DeleteRule(string topic, string subscription, string rule);

    /// <summary>Returns a queue, or null when it does not exist. Called on any thread.</summary>
    QueueDescription? GetQueue(string name);

    /// <summary>Returns a topic, or null when it does not exist. Called on any thread.</summary>
    TopicDescription? GetTopic(string name);

    /// <summary>Returns a subscription, or null when it does not exist. Called on any thread.</summary>
    SubscriptionDescription? GetSubscription(string topic, string subscription);

    /// <summary>Returns a rule, or null when it does not exist. Called on any thread.</summary>
    RuleDescription? GetRule(string topic, string subscription, string rule);

    /// <summary>Lists queues. Called on any thread.</summary>
    IReadOnlyList<QueueDescription> ListQueues(int skip, int top);

    /// <summary>Lists topics. Called on any thread.</summary>
    IReadOnlyList<TopicDescription> ListTopics(int skip, int top);

    /// <summary>Lists the subscriptions of a topic. Empty when the topic does not exist. Called on any thread.</summary>
    IReadOnlyList<SubscriptionDescription> ListSubscriptions(string topic, int skip, int top);

    /// <summary>Lists the rules of a subscription. Empty when the subscription does not exist. Called on any thread.</summary>
    IReadOnlyList<RuleDescription> ListRules(string topic, string subscription, int skip, int top);

    /// <summary>
    /// Returns the counts and times of an entity, or null when it does not exist. Called on any thread. Takes the entity lock
    /// for a moment.
    /// </summary>
    EntityRuntimeInfo? GetRuntimeInfo(string path);
}

/// <summary>The counts and times of an entity at one moment.</summary>
/// <param name="ActiveMessageCount">Messages that are available or locked.</param>
/// <param name="DeadLetterMessageCount">Messages in the dead-letter subqueue.</param>
/// <param name="ScheduledMessageCount">Messages that wait for their scheduled time.</param>
/// <param name="TransferMessageCount">Messages that wait to be forwarded.</param>
/// <param name="TransferDeadLetterMessageCount">Messages that could not be forwarded.</param>
/// <param name="SizeInBytes">The size of all stored messages.</param>
/// <param name="SubscriptionCount">For a topic: its subscriptions.</param>
/// <param name="CreatedAt">When the entity was created.</param>
/// <param name="UpdatedAt">When its description last changed.</param>
/// <param name="AccessedAt">When it was last used.</param>
/// <param name="SqlFilterCount">For a topic: the SQL filters of all its subscriptions.</param>
/// <param name="CorrelationFilterCount">For a topic: the correlation filters of all its subscriptions.</param>
public readonly record struct EntityRuntimeInfo(
    long ActiveMessageCount, long DeadLetterMessageCount, long ScheduledMessageCount,
    long TransferMessageCount, long TransferDeadLetterMessageCount, long SizeInBytes, int SubscriptionCount,
    DateTimeOffset CreatedAt, DateTimeOffset UpdatedAt, DateTimeOffset AccessedAt,
    int SqlFilterCount = 0, int CorrelationFilterCount = 0);
