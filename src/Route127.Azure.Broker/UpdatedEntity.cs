namespace Route127.Azure.Broker;

/// <summary>
/// What is left to do for a queue or subscription with new settings. Whoever changed it calls <see cref="Finish"/> after releasing
/// every lock.
/// </summary>
/// <param name="Entity">The entity.</param>
/// <param name="Consumers">The consumers that it can no longer have.</param>
/// <param name="DeadLetterConsumers">The consumers that its dead-letter subqueue can no longer have.</param>
internal readonly record struct UpdatedEntity(MessageEntity Entity, ClosedConsumers Consumers, ClosedConsumers DeadLetterConsumers)
{
    /// <summary>Sets the timers and tells the consumers. Called without any broker lock.</summary>
    public void Finish()
    {
        Entity.UpdateTimers();
        Consumers.Notify();
        DeadLetterConsumers.Notify();
    }
}
