using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;

namespace Route127.Azure.Broker;

/// <summary>Creates, changes and describes the entities of one broker.</summary>
/// <remarks>
/// A change is prepared without a lock: its values are checked and its rule is compiled. Whatever depends on other entities is
/// checked under the lock, in the same step as the change. Reads take no namespace lock. The clock is read before the lock,
/// because the clock of a test can run timer callbacks when it is read, and those could change the namespace.
/// </remarks>
internal sealed class NamespaceManager(
    EntityRegistry registry, BrokerClocks clocks, IMessageRewriter rewriter, IMessagePropertyReaderFactory readers,
    IRuleCompiler ruleCompiler, Forwarding forwarding, NamespaceTier tier, long maxMessageSizeInKilobytes, MemoryBudget memory,
    IExpiryObserver? expiryObserver, ILogger logger) : INamespaceManager
{
    private const string DefaultRuleName = "$Default";

    // Held for every change. It comes before every other broker lock, and sinks are told about closed consumers after it.
    private readonly Lock _lock = registry.SyncRoot;

    // Watches every entity that has a time after which it is deleted when nobody uses it.
    private readonly IdleDeletion _idle = new(registry, clocks.Broker, forwarding.TimerRetries, logger);

    private long _lastId;

    public BrokerResult<QueueDescription> CreateQueue(QueueDescription queue)
    {
        ArgumentNullException.ThrowIfNull(queue);
        if (IsRefused(EntityValidation.Validate(queue, tier), out var error))
        {
            return new BrokerResult<QueueDescription>(error, null);
        }

        var created = EntityDefaults.Fill(queue, maxMessageSizeInKilobytes);
        created = created with { AuthorizationRules = EntityUpdates.FillKeys(created.AuthorizationRules, current: null) };
        var now = GetNow();
        lock (_lock)
        {
            error = registry.CheckCanAdd(created.Name);
            if (error.IsSuccess)
            {
                error = CheckForwardingTargets(created);
            }

            if (error.IsSuccess)
            {
                error = CheckMemory();
            }

            if (error.IsSuccess)
            {
                var entity = CreateEntity(created.Name, EntityKind.Queue, created, now);
                registry.Add(entity);
                _idle.Watch(entity, now);
            }
        }

        if (!error.IsSuccess)
        {
            memory.LogRefusal();

            return new BrokerResult<QueueDescription>(error, null);
        }

        _idle.UpdateTimer();
        BrokerLog.EntityCreated(logger, EntityKind.Queue, created.Name);

        return new BrokerResult<QueueDescription>(default, created);
    }

    public BrokerResult<QueueDescription> UpdateQueue(QueueDescription queue)
    {
        ArgumentNullException.ThrowIfNull(queue);
        if (!registry.TryGet<MessageEntity>(queue.Name, out var entity))
        {
            return new BrokerResult<QueueDescription>(EntityErrors.NotFound(queue.Name), null);
        }

        // The configuration file allows a shorter window than a request does. A client that sends every value back must not
        // fail because of it. Only this check leaves the window out: the change below must still apply it, because another
        // update can change the window in between.
        var current = (QueueDescription)entity.Description;
        var validated = queue.DuplicateDetectionHistoryTimeWindow == current.DuplicateDetectionHistoryTimeWindow
            ? queue with { DuplicateDetectionHistoryTimeWindow = null }
            : queue;

        // This needs no lock, because the settings that it compares with the current ones never change. A comparison with a
        // setting that can change belongs under the lock.
        if (IsRefused(EntityValidation.ValidateUpdate(validated, current, tier), out var error))
        {
            return new BrokerResult<QueueDescription>(error, null);
        }

        QueueDescription updated;
        UpdatedEntity change;
        var now = GetNow();
        lock (_lock)
        {
            error = IsCurrent(entity) ? CheckForwardingTargets(queue) : EntityErrors.NotFound(entity.Path);
            if (!error.IsSuccess)
            {
                return new BrokerResult<QueueDescription>(error, null);
            }

            updated = EntityUpdates.Merge(queue, (QueueDescription)entity.Description);
            change = entity.Update(new EntitySettings(updated), now);
            _idle.Watch(entity, now);
        }

        _idle.UpdateTimer();
        change.Finish();

        BrokerLog.EntityUpdated(logger, EntityKind.Queue, entity.Path);

        return new BrokerResult<QueueDescription>(default, updated);
    }

    public BrokerResult<TopicDescription> CreateTopic(TopicDescription topic)
    {
        ArgumentNullException.ThrowIfNull(topic);
        if (IsRefused(EntityValidation.Validate(topic, tier), out var error))
        {
            return new BrokerResult<TopicDescription>(error, null);
        }

        var created = EntityDefaults.Fill(topic, maxMessageSizeInKilobytes);
        created = created with { AuthorizationRules = EntityUpdates.FillKeys(created.AuthorizationRules, current: null) };
        var now = GetNow();
        lock (_lock)
        {
            error = registry.CheckCanAdd(created.Name);
            if (error.IsSuccess)
            {
                error = CheckMemory();
            }

            if (error.IsSuccess)
            {
                // Its subqueue gets the id after its own.
                var entity = new TopicEntity(
                    _lastId + 1, new EntitySettings(created), clocks, rewriter, readers, forwarding, now, memory, logger);
                _lastId += 2;
                registry.Add(entity);
                _idle.Watch(entity, now);
            }
        }

        if (!error.IsSuccess)
        {
            memory.LogRefusal();

            return new BrokerResult<TopicDescription>(error, null);
        }

        _idle.UpdateTimer();
        BrokerLog.EntityCreated(logger, EntityKind.Topic, created.Name);

        return new BrokerResult<TopicDescription>(default, created);
    }

    public BrokerResult<TopicDescription> UpdateTopic(TopicDescription topic)
    {
        ArgumentNullException.ThrowIfNull(topic);
        if (!registry.TryGet<TopicEntity>(topic.Name, out var entity))
        {
            return new BrokerResult<TopicDescription>(EntityErrors.NotFound(topic.Name), null);
        }

        // As for a queue.
        var current = entity.Description;
        var validated = topic.DuplicateDetectionHistoryTimeWindow == current.DuplicateDetectionHistoryTimeWindow
            ? topic with { DuplicateDetectionHistoryTimeWindow = null }
            : topic;

        if (IsRefused(EntityValidation.ValidateUpdate(validated, current, tier), out var error))
        {
            return new BrokerResult<TopicDescription>(error, null);
        }

        TopicDescription updated;
        var now = GetNow();
        lock (_lock)
        {
            if (!IsCurrent(entity))
            {
                return new BrokerResult<TopicDescription>(EntityErrors.NotFound(entity.Path), null);
            }

            updated = EntityUpdates.Merge(topic, entity.Description);
            entity.Update(new EntitySettings(updated), now);
            _idle.Watch(entity, now);
        }

        _idle.UpdateTimer();
        entity.UpdateTimer();

        BrokerLog.EntityUpdated(logger, EntityKind.Topic, entity.Path);

        return new BrokerResult<TopicDescription>(default, updated);
    }

    public BrokerResult<SubscriptionDescription> CreateSubscription(SubscriptionDescription subscription, RuleDescription? defaultRule)
    {
        ArgumentNullException.ThrowIfNull(subscription);
        if (IsRefused(EntityValidation.Validate(subscription), out var error))
        {
            return new BrokerResult<SubscriptionDescription>(error, null);
        }

        var rule = Prepare(defaultRule ?? new RuleDescription(DefaultRuleName, new TrueFilter()));
        if (!rule.IsSuccess)
        {
            return new BrokerResult<SubscriptionDescription>(rule.Error, null);
        }

        var created = EntityDefaults.Fill(subscription);
        var now = GetNow();
        lock (_lock)
        {
            if (!registry.TryGet<TopicEntity>(created.TopicName, out var topic))
            {
                return new BrokerResult<SubscriptionDescription>(EntityErrors.NotFound(created.TopicName), null);
            }

            created = created with { TopicName = topic.Path };
            var path = GetPath(created.TopicName, created.Name);
            error = topic.TryGetSubscription(created.Name, out _) ? EntityErrors.AlreadyExists(path) : topic.CheckSubscriptionLimit();
            if (error.IsSuccess)
            {
                error = topic.CheckFilterLimit(removed: null, rule.Value);
            }

            if (error.IsSuccess)
            {
                error = CheckForwardingTargets(created);
            }

            if (error.IsSuccess)
            {
                error = CheckMemory();
            }

            if (error.IsSuccess)
            {
                var entity = CreateEntity(path, EntityKind.Subscription, created, now, topic);
                topic.AddSubscription(new Subscription(entity, rule.Value), now);
                _idle.Watch(entity, now);
            }
        }

        if (!error.IsSuccess)
        {
            memory.LogRefusal();

            return new BrokerResult<SubscriptionDescription>(error, null);
        }

        _idle.UpdateTimer();
        BrokerLog.EntityCreated(logger, EntityKind.Subscription, GetPath(created.TopicName, created.Name));

        return new BrokerResult<SubscriptionDescription>(default, created);
    }

    public BrokerResult<SubscriptionDescription> UpdateSubscription(SubscriptionDescription subscription)
    {
        ArgumentNullException.ThrowIfNull(subscription);
        if (!TryGetSubscription(subscription.TopicName, subscription.Name, out _, out var existing))
        {
            return new BrokerResult<SubscriptionDescription>(
                EntityErrors.NotFound(GetPath(subscription.TopicName, subscription.Name)), null);
        }

        if (IsRefused(EntityValidation.ValidateUpdate(subscription, existing.Description), out var error))
        {
            return new BrokerResult<SubscriptionDescription>(error, null);
        }

        SubscriptionDescription updated;
        UpdatedEntity change;
        var now = GetNow();
        lock (_lock)
        {
            error = IsCurrent(existing) ? CheckForwardingTargets(subscription) : EntityErrors.NotFound(existing.Entity.Path);
            if (!error.IsSuccess)
            {
                return new BrokerResult<SubscriptionDescription>(error, null);
            }

            updated = EntityUpdates.Merge(subscription, existing.Description);
            change = existing.Entity.Update(new EntitySettings(updated), now);
            _idle.Watch(existing.Entity, now);
        }

        _idle.UpdateTimer();
        change.Finish();

        BrokerLog.EntityUpdated(logger, EntityKind.Subscription, existing.Entity.Path);

        return new BrokerResult<SubscriptionDescription>(default, updated);
    }

    public BrokerError CreateRule(string topic, string subscription, RuleDescription rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        var added = Prepare(rule);
        if (!added.IsSuccess)
        {
            return added.Error;
        }

        var now = GetNow();
        BrokerError error;
        lock (_lock)
        {
            if (!TryGetSubscription(topic, subscription, out var parent, out var existing))
            {
                return EntityErrors.NotFound(GetPath(topic, subscription));
            }

            if (existing.FindRule(rule.Name) is not null)
            {
                return EntityErrors.AlreadyExists(GetRulePath(topic, subscription, rule.Name));
            }

            error = parent.CheckFilterLimit(removed: null, added.Value);
            if (error.IsSuccess)
            {
                error = CheckMemory();
            }

            if (error.IsSuccess)
            {
                existing.AddRule(added.Value);
                parent.OnRuleChanged(removed: null, added.Value);
                existing.Entity.MarkUsed(now);
            }
        }

        if (!error.IsSuccess)
        {
            memory.LogRefusal();

            return error;
        }

        return default;
    }

    public BrokerError UpdateRule(string topic, string subscription, RuleDescription rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        var prepared = Prepare(rule);
        if (!prepared.IsSuccess)
        {
            return prepared.Error;
        }

        var now = GetNow();
        lock (_lock)
        {
            if (!TryGetRule(topic, subscription, rule.Name, out var parent, out var existing, out var current, out var error))
            {
                return error;
            }

            var updated = prepared.Value with
            {
                Description = rule with { Name = current.Description.Name, CreatedAt = current.Description.CreatedAt },
            };
            error = parent.CheckFilterLimit(current, updated);
            if (!error.IsSuccess)
            {
                return error;
            }

            existing.ReplaceRule(updated);
            parent.OnRuleChanged(current, updated);
            existing.Entity.MarkUsed(now);
        }

        return default;
    }

    public BrokerError DeleteQueue(string name)
    {
        DeletedEntities deleted;
        lock (_lock)
        {
            if (!registry.TryGet<MessageEntity>(name, out var queue))
            {
                return EntityErrors.NotFound(name);
            }

            deleted = Remove(queue);
        }

        _idle.UpdateTimer();
        deleted.Finish();
        deleted.Log(logger);

        return default;
    }

    public BrokerError DeleteTopic(string name)
    {
        DeletedEntities deleted;
        lock (_lock)
        {
            if (!registry.TryGet<TopicEntity>(name, out var topic))
            {
                return EntityErrors.NotFound(name);
            }

            deleted = Remove(topic);
        }

        _idle.UpdateTimer();
        deleted.Finish();
        deleted.Log(logger);

        return default;
    }

    /// <summary>
    /// Deletes every entity and refuses new ones, so that the broker clock holds no timer and lets go of the broker. Called
    /// without any broker lock. A second call does nothing.
    /// </summary>
    public void Close()
    {
        List<DeletedEntities> deleted = [];
        lock (_lock)
        {
            registry.Close();
            foreach (var entity in registry.Entities)
            {
                deleted.Add(entity is TopicEntity topic ? Remove(topic) : Remove((MessageEntity)entity));
            }
        }

        _idle.UpdateTimer();
        foreach (var entities in deleted)
        {
            entities.Finish();
        }
    }

    public BrokerError DeleteSubscription(string topic, string subscription)
    {
        DeletedEntities deleted;
        var now = GetNow();
        lock (_lock)
        {
            if (!TryGetSubscription(topic, subscription, out var parent, out var existing))
            {
                return EntityErrors.NotFound(GetPath(topic, subscription));
            }

            _idle.Forget(existing.Entity);
            deleted = parent.DeleteSubscription(existing.Entity, now);
        }

        _idle.UpdateTimer();
        deleted.Finish();
        deleted.Log(logger);

        return default;
    }

    public BrokerError DeleteRule(string topic, string subscription, string rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        var now = GetNow();
        lock (_lock)
        {
            if (!TryGetRule(topic, subscription, rule, out var parent, out var existing, out var current, out var error))
            {
                return error;
            }

            existing.RemoveRule(rule);
            parent.OnRuleChanged(current, added: null);
            existing.Entity.MarkUsed(now);
        }

        return default;
    }

    public QueueDescription? GetQueue(string name) =>
        registry.TryGet<MessageEntity>(name, out var queue) ? (QueueDescription)queue.Description : null;

    public TopicDescription? GetTopic(string name) => registry.TryGet<TopicEntity>(name, out var topic) ? topic.Description : null;

    public SubscriptionDescription? GetSubscription(string topic, string subscription) =>
        TryGetSubscription(topic, subscription, out _, out var existing) ? existing.Description : null;

    public RuleDescription? GetRule(string topic, string subscription, string rule)
    {
        ArgumentNullException.ThrowIfNull(rule);

        return TryGetSubscription(topic, subscription, out _, out var existing) ? existing.FindRule(rule)?.Description : null;
    }

    public IReadOnlyList<QueueDescription> ListQueues(int skip, int top) =>
        GetPage(registry.Entities.OfType<MessageEntity>().Select(queue => (QueueDescription)queue.Description), skip, top);

    public IReadOnlyList<TopicDescription> ListTopics(int skip, int top) =>
        GetPage(registry.Entities.OfType<TopicEntity>().Select(topic => topic.Description), skip, top);

    public IReadOnlyList<SubscriptionDescription> ListSubscriptions(string topic, int skip, int top) =>
        registry.TryGet<TopicEntity>(topic, out var existing)
            ? GetPage(existing.Subscriptions.Select(subscription => subscription.Description), skip, top)
            : [];

    public IReadOnlyList<RuleDescription> ListRules(string topic, string subscription, int skip, int top)
    {
        if (!TryGetSubscription(topic, subscription, out _, out var existing))
        {
            return [];
        }

        // Already sorted by name.
        var rules = existing.Rules;
        rules = rules[Math.Clamp(skip, 0, rules.Length)..];
        rules = rules[..Math.Clamp(top, 0, rules.Length)];
        var page = new RuleDescription[rules.Length];
        for (var i = 0; i < page.Length; i++)
        {
            page[i] = rules[i].Description;
        }

        return page;
    }

    public EntityRuntimeInfo? GetRuntimeInfo(string path)
    {
        ArgumentNullException.ThrowIfNull(path);
        if (!registry.TryGetEntity(path, out var entity))
        {
            return null;
        }

        return entity switch
        {
            TopicEntity topic => topic.GetRuntimeInfo(),
            MessageEntity { Kind: EntityKind.Queue or EntityKind.Subscription } queue => queue.GetRuntimeInfo(),
            _ => null,
        };
    }

    /// <summary>
    /// Removes a queue and its messages. Called under the lock, and followed by <see cref="IdleDeletion.UpdateTimer"/> and
    /// <see cref="DeletedEntities.Finish"/>.
    /// </summary>
    private DeletedEntities Remove(MessageEntity queue)
    {
        _idle.Forget(queue);

        return registry.DeleteQueue(queue);
    }

    /// <summary>Removes a topic and its subscriptions. Called and followed as for a queue.</summary>
    private DeletedEntities Remove(TopicEntity topic)
    {
        _idle.Forget(topic);

        return registry.DeleteTopic(topic);
    }

    private static string GetPath(string topic, string subscription) => $"{topic}/Subscriptions/{subscription}";

    private static string GetRulePath(string topic, string subscription, string rule) => $"{GetPath(topic, subscription)}/Rules/{rule}";

    private static bool IsRefused(IReadOnlyList<EntityPropertyError> errors, out BrokerError error)
    {
        error = errors.Count > 0 ? errors[0].Error : default;

        return errors.Count > 0;
    }

    /// <summary>Returns a part of a list that is already sorted by name.</summary>
    private static IReadOnlyList<T> GetPage<T>(IEnumerable<T> entities, int skip, int top)
        where T : EntityDescription => [.. entities.Skip(skip).Take(top)];

    /// <summary>The time of the broker clock in UTC ticks. Never called under a lock.</summary>
    private long GetNow() => EntityTimes.GetTicks(clocks.Broker);

    /// <summary>Creates a queue or subscription with its dead-letter subqueue. Called under the lock.</summary>
    private MessageEntity CreateEntity(
        string path, EntityKind kind, ReceivableDescription description, long nowTicks, TopicEntity? topic = null)
    {
        // The two subqueues get the ids after that of their parent.
        var id = _lastId + 1;
        _lastId += 3;

        return new MessageEntity(
            id, path, kind, new EntitySettings(description), clocks, rewriter, forwarding, nowTicks, topic?.Size ?? new EntitySize(memory),
            topic, expiryObserver, logger);
    }

    /// <summary>
    /// Refuses something new while the memory budget is used up. The last check, so that a client still learns that an entity exists.
    /// Called under the lock, and followed by <see cref="MemoryBudget.LogRefusal"/> when it fails.
    /// </summary>
    private BrokerError CheckMemory() => memory.HasRoom() ? default : memory.Refusal;

    /// <summary>Checks and compiles a rule. Called without a lock, because compiling can take long.</summary>
    private BrokerResult<StoredRule> Prepare(RuleDescription rule)
    {
        if (IsRefused(EntityValidation.Validate(rule), out var error))
        {
            return new BrokerResult<StoredRule>(error, null);
        }

        var compiled = ruleCompiler.Compile(rule);
        if (!compiled.IsSuccess)
        {
            return new BrokerResult<StoredRule>(compiled.Error, null);
        }

        var createdAt = new DateTimeOffset(GetNow(), TimeSpan.Zero);

        return new BrokerResult<StoredRule>(default, new StoredRule(rule with { CreatedAt = createdAt }, compiled.Value));
    }

    /// <summary>
    /// Checks that the forwarding targets in a request exist. A queue can forward to itself: a recorded update shows that the
    /// service accepts it. Chains and circles of several entities are accepted too, and end at <see cref="Forwarding.MaxHops"/>.
    /// Called under the lock.
    /// </summary>
    private BrokerError CheckForwardingTargets(ReceivableDescription entity)
    {
        var error = CheckForwardingTarget(nameof(entity.ForwardTo), entity.ForwardTo);

        return error.IsSuccess
            ? CheckForwardingTarget(nameof(entity.ForwardDeadLetteredMessagesTo), entity.ForwardDeadLetteredMessagesTo)
            : error;
    }

    private BrokerError CheckForwardingTarget(string property, string? target)
    {
        // Validation has already refused a target that is not a name or a URI.
        if (string.IsNullOrEmpty(target) || (EntityPath.TryGetForwardingTarget(target, out var name) && registry.Contains(name)))
        {
            return default;
        }

        return new BrokerError(
            BrokerErrorCode.ForwardingTargetNotFound,
            $"The value supplied must be the name of an existing queue or topic.\r\nParameter name: {property}\r\nActual value was {target}.");
    }

    /// <summary>Whether an entity that was found without the lock is still the one with its name. Called under the lock.</summary>
    private bool IsCurrent(IMessageEntity entity) =>
        registry.TryGet<IMessageEntity>(entity.Path, out var current) && ReferenceEquals(current, entity);

    private bool IsCurrent(Subscription subscription) =>
        TryGetSubscription(subscription.Description.TopicName, subscription.Description.Name, out _, out var current)
        && ReferenceEquals(current, subscription);

    private bool TryGetSubscription(
        string topicName, string name, [NotNullWhen(true)] out TopicEntity? topic, [NotNullWhen(true)] out Subscription? subscription)
    {
        ArgumentNullException.ThrowIfNull(name);
        subscription = null;

        return registry.TryGet(topicName, out topic) && topic.TryGetSubscription(name, out subscription);
    }

    private bool TryGetRule(
        string topicName, string subscriptionName, string name, [NotNullWhen(true)] out TopicEntity? topic,
        [NotNullWhen(true)] out Subscription? subscription, [NotNullWhen(true)] out StoredRule? rule, out BrokerError error)
    {
        rule = null;
        if (!TryGetSubscription(topicName, subscriptionName, out topic, out subscription))
        {
            error = EntityErrors.NotFound(GetPath(topicName, subscriptionName));
            return false;
        }

        rule = subscription.FindRule(name);
        error = rule is null ? EntityErrors.NotFound(GetRulePath(topicName, subscriptionName, name)) : default;

        return rule is not null;
    }
}
