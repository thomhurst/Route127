using Microsoft.Extensions.Logging;

namespace Route127.Azure.Broker;

/// <summary>An entity that can be deleted when nobody uses it.</summary>
internal interface IIdleEntity
{
    /// <summary>The internal id. Entity locks are taken in ascending order of it.</summary>
    long Id { get; }

    /// <summary>How long nobody may use the entity before it is deleted. Null when it is never deleted.</summary>
    TimeSpan? IdleTimeout { get; }

    /// <summary>The time for which <see cref="IdleDeletion"/> has planned its next look. It alone uses this member.</summary>
    long PlannedTicks { get; set; }

    /// <summary>
    /// Returns when a client last used the entity, in UTC ticks. That is <paramref name="now"/> while something keeps it in use.
    /// Called under the namespace lock, and takes entity locks.
    /// </summary>
    long GetLastActivity(long now);
}

/// <summary>Deletes the queues, topics and subscriptions that nobody has used for their <c>AutoDeleteOnIdle</c> time.</summary>
/// <remarks>
/// Using an entity only stores the time in it. This class looks at an entity when it could be idle at the earliest, and then
/// either deletes it or plans the next look. It has one timer for the namespace, which is off while no entity can become idle.
/// <para>https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-expiration#idleness</para>
/// </remarks>
internal sealed class IdleDeletion
{
    private readonly EntityRegistry _registry;
    private readonly TimeProvider _clock;
    private readonly ILogger _logger;
    private readonly LockTimer _timer;

    // The entities that can become idle, the earliest first. Changes only under the namespace lock.
    private readonly SortedSet<IIdleEntity> _planned = new(Comparer<IIdleEntity>.Create(static (left, right) =>
        (left.PlannedTicks, left.Id).CompareTo((right.PlannedTicks, right.Id))));

    public IdleDeletion(EntityRegistry registry, TimeProvider clock, TimerRetries retries, ILogger logger)
    {
        _registry = registry;
        _clock = clock;
        _logger = logger;
        _timer = new LockTimer(clock, DeleteIdle, retries);
    }

    /// <summary>The number of entities that can become idle, for tests.</summary>
    internal int Count
    {
        get { lock (_registry.SyncRoot) { return _planned.Count; } }
    }

    /// <summary>
    /// Starts to watch a new entity, or applies its new settings. The caller has just recorded an activity. Called under the
    /// namespace lock, and followed by <see cref="UpdateTimer"/>.
    /// </summary>
    public void Watch(IIdleEntity entity, long now)
    {
        _planned.Remove(entity);
        Plan(entity, entity.GetLastActivity(now));
        AdjustTimer();
    }

    /// <summary>
    /// Forgets an entity that is deleted, and the subscriptions of a topic. Called under the namespace lock, and followed by
    /// <see cref="UpdateTimer"/>.
    /// </summary>
    public void Forget(IIdleEntity entity)
    {
        Remove(entity);
        AdjustTimer();
    }

    /// <summary>Passes changes to the timer. Called without any broker lock.</summary>
    public void UpdateTimer() => _timer.Apply();

    /// <summary>
    /// Returns when an entity that was last used at a time becomes idle, or <see cref="LockTimer.Never"/> when that is later than
    /// any date.
    /// </summary>
    private static long GetDeadline(long lastActivity, TimeSpan timeout) =>
        timeout.Ticks > DateTimeOffset.MaxValue.UtcTicks - lastActivity ? LockTimer.Never : lastActivity + timeout.Ticks;

    private void Plan(IIdleEntity entity, long lastActivity)
    {
        if (entity.IdleTimeout is { } timeout && GetDeadline(lastActivity, timeout) is var deadline and not LockTimer.Never)
        {
            entity.PlannedTicks = deadline;
            _planned.Add(entity);
        }
    }

    private void AdjustTimer()
    {
        var next = GetNextTicks();
        if (next != _timer.RequestedTicks)
        {
            _timer.Request(next);
        }
    }

    private long GetNextTicks() => _planned.Min?.PlannedTicks ?? LockTimer.Never;

    /// <summary>Deletes every entity that is idle. The callback of the timer.</summary>
    private void DeleteIdle()
    {
        // One entity at a time, so that other changes to the namespace get a turn.
        while (TakeNext(_clock.GetUtcNow().UtcTicks, out var deleted))
        {
            if (deleted is { } entities)
            {
                entities.Finish();
                entities.Log(_logger);
            }
        }

        UpdateTimer();
    }

    /// <summary>
    /// Looks at the next entity that can be idle, and deletes it when it is. Returns false when there is none, and then sets the
    /// timer again.
    /// </summary>
    private bool TakeNext(long now, out DeletedEntities? deleted)
    {
        deleted = null;
        lock (_registry.SyncRoot)
        {
            if (_planned.Min is not { } entity || entity.PlannedTicks > now)
            {
                _timer.Request(GetNextTicks());
                return false;
            }

            _planned.Remove(entity);

            deleted = TryDelete(entity, now, out var lastActivity);
            if (deleted is null)
            {
                Plan(entity, lastActivity);
            }

            return true;
        }
    }

    /// <summary>
    /// Deletes an entity, unless it was used since the look was planned. The check and the deletion happen under the same locks, so
    /// an operation at that moment either keeps the entity or finds it deleted. Called under the namespace lock.
    /// </summary>
    private DeletedEntities? TryDelete(IIdleEntity entity, long now, out long lastActivity)
    {
        var topic = entity as TopicEntity ?? ((MessageEntity)entity).Topic;
        MessageEntity[] stores = entity is MessageEntity store
            ? [store]
            : [.. topic!.Subscriptions.Select(subscription => subscription.Entity).OrderBy(subscription => subscription.Id)];

        using var locks = new EntityLocks(topic, stores);
        lastActivity = entity.GetLastActivity(now);

        // Every change of the settings plans the entity again, so one without a timeout never gets here.
        if (GetDeadline(lastActivity, entity.IdleTimeout ?? TimeSpan.MaxValue) > now)
        {
            return null;
        }

        if (entity is TopicEntity idleTopic)
        {
            Remove(idleTopic);
            return _registry.DeleteTopic(idleTopic);
        }

        // The topic was in use when its subscription was, and loses that time with the subscription. So it keeps the time itself.
        return topic is null ? _registry.DeleteQueue(stores[0]) : topic.DeleteSubscription(stores[0], lastActivity);
    }

    private void Remove(IIdleEntity entity)
    {
        _planned.Remove(entity);
        if (entity is TopicEntity topic)
        {
            foreach (var subscription in topic.Subscriptions)
            {
                _planned.Remove(subscription.Entity);
            }
        }
    }

    /// <summary>
    /// Holds the locks of several entities with their subqueues. They are taken in ascending internal id: a topic has a lower one
    /// than its subscriptions, and the subqueues have the ones after that of their parent.
    /// </summary>
    private readonly ref struct EntityLocks
    {
        private readonly List<Lock> _locks = [];

        public EntityLocks(TopicEntity? topic, MessageEntity[] entities)
        {
            if (topic is not null)
            {
                Enter(topic.SyncRoot);
                EnterIfCreated(topic.CreatedTransferDeadLetterQueue);
            }

            foreach (var entity in entities)
            {
                Enter(entity.SyncRoot);
                Enter(entity.DeadLetterQueue!.SyncRoot);
                EnterIfCreated(entity.CreatedTransferDeadLetterQueue);
            }
        }

        public void Dispose()
        {
            foreach (var held in _locks)
            {
                held.Exit();
            }
        }

        // The lock of its parent is held, so it cannot be created before the deletion.
        private void EnterIfCreated(MessageEntity? transferDeadLetterQueue)
        {
            if (transferDeadLetterQueue is not null)
            {
                Enter(transferDeadLetterQueue.SyncRoot);
            }
        }

        private void Enter(Lock entityLock)
        {
            entityLock.Enter();
            _locks.Add(entityLock);
        }
    }
}
