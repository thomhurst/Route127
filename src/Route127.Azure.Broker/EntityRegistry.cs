using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;

namespace Route127.Azure.Broker;

/// <summary>The queues and topics of one namespace by name. Subscriptions belong to their topic.</summary>
/// <remarks>Any thread can read it without a lock. Changes only under the namespace lock.</remarks>
internal sealed class EntityRegistry
{
    // One dictionary, because a queue and a topic cannot share a name. The namespace lock already serialises changes, so one
    // internal lock is enough.
    private readonly ConcurrentDictionary<string, IMessageEntity> _entities =
        new(concurrencyLevel: 1, capacity: 16, StringComparer.OrdinalIgnoreCase);

    private readonly SortedSnapshot<IMessageEntity> _sorted;

    // Guarded by the namespace lock.
    private bool _isClosed;

    /// <summary>The namespace lock. Held for every change, and taken before every other broker lock.</summary>
    public Lock SyncRoot { get; } = new();

    public EntityRegistry() => _sorted = new SortedSnapshot<IMessageEntity>(_entities);

    /// <summary>The queues and topics at this moment, sorted by name.</summary>
    public IReadOnlyList<IMessageEntity> Entities => _sorted.Get();

    /// <summary>
    /// Finds the entity that a path names. Takes no lock and does not allocate, except the first time that a subqueue for transfers
    /// is needed. Not called under a lock.
    /// </summary>
    public bool TryGetEntity(ReadOnlySpan<char> path, [NotNullWhen(true)] out IMessageEntity? entity)
    {
        entity = null;

        if (!EntityPath.TryParse(path, out var parts)
            || !_entities.GetAlternateLookup<ReadOnlySpan<char>>().TryGetValue(parts.Name, out var main))
        {
            return false;
        }

        if (!parts.SubscriptionName.IsEmpty)
        {
            main = main is TopicEntity topic && topic.TryGetSubscription(parts.SubscriptionName, out var subscription)
                ? subscription.Entity
                : null;
        }

        // A topic has no dead-letter subqueue.
        entity = parts.Kind switch
        {
            EntityKind.DeadLetterQueue => (main as MessageEntity)?.DeadLetterQueue,
            EntityKind.TransferDeadLetterQueue =>
                main is TopicEntity viaTopic ? viaTopic.GetTransferDeadLetterQueue() : (main as MessageEntity)?.GetTransferDeadLetterQueue(),
            _ => main,
        };

        return entity is not null;
    }

    /// <summary>Whether a queue or topic has this name.</summary>
    public bool Contains(string name) => _entities.ContainsKey(name);

    /// <summary>Checks that the name of a new queue or topic is free and that there is room for it. Called under the namespace lock.</summary>
    public BrokerError CheckCanAdd(string name)
    {
        if (_isClosed)
        {
            return new BrokerError(BrokerErrorCode.ServerBusy, "The server is stopping.");
        }

        if (Contains(name))
        {
            return EntityErrors.AlreadyExists(name);
        }

        return _entities.Count < EntityLimits.EntitiesPerNamespace
            ? default
            : EntityErrors.LimitReached("The namespace", EntityLimits.EntitiesPerNamespace, "queues and topics");
    }

    /// <summary>Finds a queue or topic by its name alone.</summary>
    /// <typeparam name="T"><see cref="MessageEntity"/> for a queue, or <see cref="TopicEntity"/>.</typeparam>
    public bool TryGet<T>(string name, [NotNullWhen(true)] out T? entity)
        where T : class, IMessageEntity
    {
        entity = _entities.TryGetValue(name, out var found) ? found as T : null;

        return entity is not null;
    }

    /// <summary>Adds a queue or topic whose name is free. Called under the namespace lock.</summary>
    public void Add(IMessageEntity entity)
    {
        _entities[entity.Path] = entity;
        _sorted.Invalidate();
    }

    /// <summary>Refuses new queues and topics from now on. Called under the namespace lock.</summary>
    public void Close() => _isClosed = true;

    /// <summary>Removes a queue and deletes it. Called under the namespace lock.</summary>
    public DeletedEntities DeleteQueue(MessageEntity queue)
    {
        Remove(queue);

        return new DeletedEntities(null, ClosedConsumers.None, [queue.Delete()]);
    }

    /// <summary>Removes a topic, and deletes it with its subscriptions. Called under the namespace lock.</summary>
    public DeletedEntities DeleteTopic(TopicEntity topic)
    {
        Remove(topic);
        var consumers = topic.Delete();

        return new DeletedEntities(topic, consumers, [.. topic.Subscriptions.Select(subscription => subscription.Entity.Delete())]);
    }

    private void Remove(IMessageEntity entity)
    {
        _entities.TryRemove(entity.Path, out _);
        _sorted.Invalidate();
    }
}
