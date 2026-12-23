namespace Route127.Azure.Broker;

/// <summary>One operation of a transaction. It has been checked, and holds what it needs so that a commit cannot fail for lack of space.</summary>
/// <remarks>
/// A commit calls <see cref="Prepare"/>, <see cref="Include"/>, <see cref="Check"/> and <see cref="Apply"/>, each for all operations
/// before the next. When it cannot apply them, and for a rollback, <see cref="Undo"/> is called instead of <see cref="Apply"/>.
/// </remarks>
internal abstract class TransactionOperation
{
    /// <summary>Does what must not happen under an entity lock, such as evaluating rules. Called without any broker lock.</summary>
    /// <param name="now">The time in UTC ticks.</param>
    public virtual void Prepare(long now)
    {
    }

    /// <summary>Names the entities that <see cref="Apply"/> changes. Called without any broker lock.</summary>
    public abstract void Include(TransactionCommit commit);

    /// <summary>Checks that the operation is still possible. Changes nothing. Called under the locks of all entities.</summary>
    public abstract BrokerError Check();

    /// <summary>Makes the change, without a dispatch. Cannot fail. Called under the locks of all entities.</summary>
    public abstract void Apply(TransactionCommit commit);

    /// <summary>Logs what <see cref="Apply"/> did. Called after the commit, without any broker lock.</summary>
    public virtual void OnCommitted()
    {
    }

    /// <summary>Returns everything to where it was. Called without any broker lock, also after the entity was deleted.</summary>
    /// <param name="now">The time in UTC ticks.</param>
    public abstract void Undo(long now);
}

/// <summary>Applies the operations of one transaction under the locks of all entities that they change.</summary>
/// <param name="now">The time of the commit, in UTC ticks.</param>
internal sealed class TransactionCommit(long now)
{
    // By internal id, which is the order in which the locks are taken.
    private readonly SortedList<long, Participant> _participants = [];

    /// <summary>The time of the commit, in UTC ticks.</summary>
    public long Now { get; } = now;

    /// <summary>Whether the operations were applied, so that they can no longer be undone.</summary>
    public bool IsApplied { get; private set; }

    /// <summary>What the commit does to an entity that takes part.</summary>
    public Participant this[MessageEntity entity] => _participants[entity.Id];

    /// <summary>Adds a queue, a subscription or a subqueue, with the dead-letter subqueue that its messages can move to.</summary>
    public void Include(MessageEntity entity)
    {
        if (_participants.TryAdd(entity.Id, new Participant(entity.SyncRoot, entity, null)) && entity.DeadLetterQueue is { } deadLetterQueue)
        {
            _participants.TryAdd(deadLetterQueue.Id, new Participant(deadLetterQueue.SyncRoot, deadLetterQueue, null));
        }
    }

    /// <summary>Adds a topic, without its subscriptions.</summary>
    public void Include(TopicEntity topic) => _participants.TryAdd(topic.Id, new Participant(topic.SyncRoot, null, topic));

    /// <summary>
    /// Applies the operations, or changes nothing and returns the reason. Consumers get messages only after all changes. Called
    /// without any broker lock.
    /// </summary>
    public BrokerError Run(List<TransactionOperation> operations)
    {
        foreach (var operation in operations)
        {
            operation.Include(this);
        }

        var participants = _participants.Values;
        var entered = 0;
        try
        {
            for (; entered < participants.Count; entered++)
            {
                participants[entered].Lock.Enter();
            }

            foreach (var operation in operations)
            {
                var error = operation.Check();
                if (!error.IsSuccess)
                {
                    return error;
                }
            }

            IsApplied = true;
            foreach (var operation in operations)
            {
                operation.Apply(this);
            }

            foreach (var participant in participants)
            {
                participant.Entity?.DispatchCommitted(participant.HasSent, Now);
            }

            return default;
        }
        finally
        {
            while (entered > 0)
            {
                participants[--entered].Lock.Exit();
            }
        }
    }

    /// <summary>Does what the changes left for after the locks. Called without any broker lock.</summary>
    public void Finish()
    {
        foreach (var participant in _participants.Values)
        {
            participant.Entity?.Finish(participant.FollowUp);
            participant.Topic?.UpdateTimer();
            if (participant.DeadLetteredCount > 0)
            {
                participant.Entity!.LogStoredDeadLettered(participant.DeadLetteredCount);
            }
        }
    }

    /// <summary>An entity that a commit changes.</summary>
    internal sealed class Participant(Lock entityLock, MessageEntity? entity, TopicEntity? topic)
    {
        /// <summary>What the changes leave for after the locks.</summary>
        public FollowUp FollowUp;

        public Lock Lock { get; } = entityLock;

        public MessageEntity? Entity { get; } = entity;

        public TopicEntity? Topic { get; } = topic;

        /// <summary>Whether the entity got messages that were sent.</summary>
        public bool HasSent { get; set; }

        /// <summary>How many of the messages that were sent went directly to the dead-letter subqueue of the entity.</summary>
        public int DeadLetteredCount { get; set; }
    }
}
