using Microsoft.Extensions.Logging;

namespace Route127.Azure.Broker;

/// <summary>
/// What is left to do for a deleted queue or subscription. Whoever deleted it calls <see cref="Finish"/> after releasing every
/// lock.
/// </summary>
/// <param name="Entity">The entity.</param>
/// <param name="Consumers">The consumers that it had.</param>
/// <param name="DeadLetterConsumers">The consumers that its dead-letter subqueue had.</param>
/// <param name="TransferDeadLetterConsumers">The consumers that its subqueue for failed transfers had.</param>
internal readonly record struct DeletedEntity(
    MessageEntity Entity, ClosedConsumers Consumers, ClosedConsumers DeadLetterConsumers, ClosedConsumers TransferDeadLetterConsumers)
{
    /// <summary>Stops the timers, so that the clock lets go of the entity, and tells the consumers. Called without any broker lock.</summary>
    public void Finish()
    {
        Entity.UpdateTimers();
        Consumers.Notify();
        DeadLetterConsumers.Notify();
        TransferDeadLetterConsumers.Notify();
    }
}

/// <summary>
/// What is left to do for everything that one deletion removed. Whoever deleted it calls <see cref="Finish"/> after releasing
/// every lock.
/// </summary>
/// <param name="Topic">The topic, when it was deleted.</param>
/// <param name="TopicConsumers">The consumers that the subqueue of the topic for failed transfers had.</param>
/// <param name="Entities">The queue, or the subscriptions.</param>
internal readonly record struct DeletedEntities(TopicEntity? Topic, ClosedConsumers TopicConsumers, DeletedEntity[] Entities)
{
    /// <inheritdoc cref="DeletedEntity.Finish"/>
    public void Finish()
    {
        Topic?.UpdateTimer();
        TopicConsumers.Notify();
        foreach (var entity in Entities)
        {
            entity.Finish();
        }
    }

    /// <summary>Logs the deletion. That of a topic includes its subscriptions. Called without any broker lock.</summary>
    public void Log(ILogger logger)
    {
        var (kind, path) = Topic is null ? (Entities[0].Entity.Kind, Entities[0].Entity.Path) : (EntityKind.Topic, Topic.Path);
        BrokerLog.EntityDeleted(logger, kind, path);
    }
}
