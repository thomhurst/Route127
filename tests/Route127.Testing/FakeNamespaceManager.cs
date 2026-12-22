using Route127.Azure.Broker;

namespace Route127.Testing;

/// <summary>
/// Stores descriptions exactly as they are given. It fills no defaults, checks only whether an entity exists, and creates no
/// <see cref="IMessageEntity"/>.
/// </summary>
public sealed class FakeNamespaceManager : INamespaceManager
{
    private readonly Lock _lock = new();
    private readonly SortedDictionary<string, QueueDescription> _queues = new(StringComparer.OrdinalIgnoreCase);
    private readonly SortedDictionary<string, TopicDescription> _topics = new(StringComparer.OrdinalIgnoreCase);
    private readonly SortedDictionary<string, SubscriptionDescription> _subscriptions = new(StringComparer.OrdinalIgnoreCase);
    private readonly SortedDictionary<string, RuleDescription> _rules = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<string, EntityRuntimeInfo> _runtimeInfo = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>When set to a failure, every change returns it and has no effect.</summary>
    public BrokerError Error { get; set; }

    /// <summary>Sets what <see cref="GetRuntimeInfo"/> returns for a path.</summary>
    public void SetRuntimeInfo(string path, EntityRuntimeInfo info)
    {
        lock (_lock)
        {
            _runtimeInfo[path] = info;
        }
    }

    public BrokerResult<QueueDescription> CreateQueue(QueueDescription queue)
    {
        lock (_lock)
        {
            return Store(_queues, queue.Name, queue, mustExist: false, isNameUsed: _topics.ContainsKey(queue.Name));
        }
    }

    public BrokerResult<QueueDescription> UpdateQueue(QueueDescription queue)
    {
        lock (_lock)
        {
            return Store(_queues, queue.Name, queue, mustExist: true);
        }
    }

    public BrokerResult<TopicDescription> CreateTopic(TopicDescription topic)
    {
        lock (_lock)
        {
            return Store(_topics, topic.Name, topic, mustExist: false, isNameUsed: _queues.ContainsKey(topic.Name));
        }
    }

    public BrokerResult<TopicDescription> UpdateTopic(TopicDescription topic)
    {
        lock (_lock)
        {
            return Store(_topics, topic.Name, topic, mustExist: true);
        }
    }

    public BrokerResult<SubscriptionDescription> CreateSubscription(SubscriptionDescription subscription, RuleDescription? defaultRule)
    {
        lock (_lock)
        {
            if (!_topics.ContainsKey(subscription.TopicName))
            {
                return new BrokerResult<SubscriptionDescription>(NotFound(), null);
            }

            var path = GetPath(subscription.TopicName, subscription.Name);
            var result = Store(_subscriptions, path, subscription, mustExist: false);
            if (result.IsSuccess)
            {
                var rule = defaultRule ?? new RuleDescription("$Default", new TrueFilter());
                _rules[GetPath(path, rule.Name)] = rule;
            }

            return result;
        }
    }

    public BrokerResult<SubscriptionDescription> UpdateSubscription(SubscriptionDescription subscription)
    {
        lock (_lock)
        {
            return Store(_subscriptions, GetPath(subscription.TopicName, subscription.Name), subscription, mustExist: true);
        }
    }

    public BrokerError CreateRule(string topic, string subscription, RuleDescription rule)
    {
        lock (_lock)
        {
            var path = GetPath(topic, subscription);

            return _subscriptions.ContainsKey(path)
                ? Store(_rules, GetPath(path, rule.Name), rule, mustExist: false).Error
                : NotFound();
        }
    }

    public BrokerError UpdateRule(string topic, string subscription, RuleDescription rule)
    {
        lock (_lock)
        {
            return Store(_rules, GetPath(topic, subscription, rule.Name), rule, mustExist: true).Error;
        }
    }

    public BrokerError DeleteQueue(string name)
    {
        lock (_lock)
        {
            return Delete(_queues, name);
        }
    }

    public BrokerError DeleteTopic(string name)
    {
        lock (_lock)
        {
            return Delete(_topics, name);
        }
    }

    public BrokerError DeleteSubscription(string topic, string subscription)
    {
        lock (_lock)
        {
            return Delete(_subscriptions, GetPath(topic, subscription));
        }
    }

    public BrokerError DeleteRule(string topic, string subscription, string rule)
    {
        lock (_lock)
        {
            return Delete(_rules, GetPath(topic, subscription, rule));
        }
    }

    public QueueDescription? GetQueue(string name)
    {
        lock (_lock)
        {
            return _queues.GetValueOrDefault(name);
        }
    }

    public TopicDescription? GetTopic(string name)
    {
        lock (_lock)
        {
            return _topics.GetValueOrDefault(name);
        }
    }

    public SubscriptionDescription? GetSubscription(string topic, string subscription)
    {
        lock (_lock)
        {
            return _subscriptions.GetValueOrDefault(GetPath(topic, subscription));
        }
    }

    public RuleDescription? GetRule(string topic, string subscription, string rule)
    {
        lock (_lock)
        {
            return _rules.GetValueOrDefault(GetPath(topic, subscription, rule));
        }
    }

    public IReadOnlyList<QueueDescription> ListQueues(int skip, int top)
    {
        lock (_lock)
        {
            return [.. _queues.Values.Skip(skip).Take(top)];
        }
    }

    public IReadOnlyList<TopicDescription> ListTopics(int skip, int top)
    {
        lock (_lock)
        {
            return [.. _topics.Values.Skip(skip).Take(top)];
        }
    }

    public IReadOnlyList<SubscriptionDescription> ListSubscriptions(string topic, int skip, int top)
    {
        lock (_lock)
        {
            return ListBelow(_subscriptions, topic, skip, top);
        }
    }

    public IReadOnlyList<RuleDescription> ListRules(string topic, string subscription, int skip, int top)
    {
        lock (_lock)
        {
            return ListBelow(_rules, GetPath(topic, subscription), skip, top);
        }
    }

    public EntityRuntimeInfo? GetRuntimeInfo(string path)
    {
        lock (_lock)
        {
            return _runtimeInfo.TryGetValue(path, out var info) ? info : null;
        }
    }

    // A separator that no entity name contains, so that "a/b" + "c" and "a" + "b/c" stay different.
    private static string GetPath(params string[] parts) => string.Join('\n', parts);

    private static BrokerError NotFound() => new(BrokerErrorCode.EntityNotFound);

    private static T[] ListBelow<T>(SortedDictionary<string, T> items, string parent, int skip, int top) =>
        [.. items
            .Where(item => item.Key.StartsWith(GetPath(parent, ""), StringComparison.OrdinalIgnoreCase))
            .Select(item => item.Value)
            .Skip(skip)
            .Take(top)];

    private BrokerResult<T> Store<T>(SortedDictionary<string, T> items, string path, T item, bool mustExist, bool isNameUsed = false)
        where T : class
    {
        if (!Error.IsSuccess)
        {
            return new BrokerResult<T>(Error, null);
        }

        if (mustExist && !items.ContainsKey(path))
        {
            return new BrokerResult<T>(NotFound(), null);
        }

        if (!mustExist && (isNameUsed || items.ContainsKey(path)))
        {
            return new BrokerResult<T>(new BrokerError(BrokerErrorCode.EntityAlreadyExists), null);
        }

        items[path] = item;

        return new BrokerResult<T>(default, item);
    }

    private BrokerError Delete<T>(SortedDictionary<string, T> items, string path)
    {
        if (!Error.IsSuccess)
        {
            return Error;
        }

        if (!items.Remove(path))
        {
            return NotFound();
        }

        // A queue cannot share its name with a topic, so this removes only what was below the deleted entity.
        RemoveBelow(_subscriptions, path);
        RemoveBelow(_rules, path);

        return default;
    }

    private static void RemoveBelow<T>(SortedDictionary<string, T> items, string parent)
    {
        foreach (var key in items.Keys.Where(key => key.StartsWith(GetPath(parent, ""), StringComparison.OrdinalIgnoreCase)).ToArray())
        {
            items.Remove(key);
        }
    }
}
