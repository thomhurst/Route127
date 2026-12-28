using Route127.Azure.Broker;

namespace Route127.Azure;

/// <summary>The settings and subscriptions of a topic. Null means the default of Azure Service Bus.</summary>
public sealed class TopicOptions
{
    private readonly string _name;
    private readonly List<CodeSubscription> _subscriptions = [];

    internal TopicOptions(string name) => _name = name;

    /// <summary>
    /// The time-to-live of messages that set none, and the longest that a message can have. By default, messages do not expire.
    /// </summary>
    public TimeSpan? DefaultMessageTimeToLive { get; set; }

    /// <summary>How long the topic can be idle before it is deleted, at least 5 minutes. By default, it is never deleted.</summary>
    public TimeSpan? AutoDeleteOnIdle { get; set; }

    /// <summary>The size limit of the topic. The default is 1024 MB.</summary>
    public long? MaxSizeInMegabytes { get; set; }

    /// <summary>
    /// The size limit of one message, at most 1024 KB. The default is 256 KB. In <see cref="Route127Tier.Premium"/>, it is at most
    /// 102,400 KB, and the default is 1024 KB.
    /// </summary>
    public long? MaxMessageSizeInKilobytes { get; set; }

    /// <summary>Whether a message with a repeated message id is dropped.</summary>
    public bool RequiresDuplicateDetection { get; set; }

    /// <summary>How long a message id is remembered. The default is 10 minutes.</summary>
    public TimeSpan? DuplicateDetectionHistoryTimeWindow { get; set; }

    internal IReadOnlyList<CodeSubscription> Subscriptions => _subscriptions;

    /// <summary>Adds a subscription. Settings that are left out have the defaults of Azure Service Bus.</summary>
    /// <param name="name">The name of the subscription.</param>
    /// <param name="configure">Changes the settings and adds rules. Without a rule, the subscription receives every message.</param>
    /// <returns>These options.</returns>
    public TopicOptions AddSubscription(string name, Action<SubscriptionOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(name);
        var subscription = new SubscriptionOptions();
        configure?.Invoke(subscription);
        _subscriptions.Add(new CodeSubscription(subscription.ToDescription(_name, name), subscription.Rules));

        return this;
    }

    internal TopicDescription ToDescription() => new(_name)
    {
        DefaultMessageTimeToLive = DefaultMessageTimeToLive,
        AutoDeleteOnIdle = AutoDeleteOnIdle,
        MaxSizeInMegabytes = MaxSizeInMegabytes,
        MaxMessageSizeInKilobytes = MaxMessageSizeInKilobytes,
        RequiresDuplicateDetection = RequiresDuplicateDetection,
        DuplicateDetectionHistoryTimeWindow = DuplicateDetectionHistoryTimeWindow,
    };
}
