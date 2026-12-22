namespace Route127.Azure.Broker;

/// <summary>
/// What is left to do for a deleted queue or subscription. Whoever deleted it calls <see cref="Finish"/> after releasing every
/// lock.
/// </summary>
/// <param name="Entity">The entity.</param>
/// <param name="Consumers">The consumers that it had.</param>
/// <param name="DeadLetterConsumers">The consumers that its dead-letter subqueue had.</param>
internal readonly record struct DeletedEntity(MessageEntity Entity, ClosedConsumers Consumers, ClosedConsumers DeadLetterConsumers)
{
    /// <summary>Stops the timers, so that the clock lets go of the entity, and tells the consumers. Called without any broker lock.</summary>
    public void Finish()
    {
        Entity.UpdateTimers();
        Consumers.Notify();
        DeadLetterConsumers.Notify();
    }
}
