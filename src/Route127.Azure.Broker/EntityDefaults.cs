namespace Route127.Azure.Broker;

/// <summary>
/// Fills the values that a request for a new entity did not supply, as the management API of Azure Service Bus does. The
/// configuration loader fills its own defaults first.
/// </summary>
/// <remarks>
/// Pure functions. A supplied value is never changed, except that an empty forwarding target becomes null: both mean "none".
/// Settings that are off when null stay null.
/// </remarks>
internal static class EntityDefaults
{
    /// <summary>Returns the queue with every value set.</summary>
    /// <param name="queue">The request.</param>
    /// <param name="maxMessageSizeInKilobytes">The server's default for the size limit of one message.</param>
    public static QueueDescription Fill(QueueDescription queue, long maxMessageSizeInKilobytes) =>
        FillReceivable(queue) with
        {
            MaxSizeInMegabytes = queue.MaxSizeInMegabytes ?? 1024,
            MaxMessageSizeInKilobytes = queue.MaxMessageSizeInKilobytes ?? maxMessageSizeInKilobytes,
            RequiresDuplicateDetection = queue.RequiresDuplicateDetection ?? false,
            DuplicateDetectionHistoryTimeWindow = queue.DuplicateDetectionHistoryTimeWindow ?? TimeSpan.FromMinutes(10),
            EnablePartitioning = queue.EnablePartitioning ?? false,
        };

    /// <summary>Returns the topic with every value set.</summary>
    /// <param name="topic">The request.</param>
    /// <param name="maxMessageSizeInKilobytes">The server's default for the size limit of one message.</param>
    public static TopicDescription Fill(TopicDescription topic, long maxMessageSizeInKilobytes) =>
        FillCommon(topic) with
        {
            MaxSizeInMegabytes = topic.MaxSizeInMegabytes ?? 1024,
            MaxMessageSizeInKilobytes = topic.MaxMessageSizeInKilobytes ?? maxMessageSizeInKilobytes,
            RequiresDuplicateDetection = topic.RequiresDuplicateDetection ?? false,
            DuplicateDetectionHistoryTimeWindow = topic.DuplicateDetectionHistoryTimeWindow ?? TimeSpan.FromMinutes(10),
            EnablePartitioning = topic.EnablePartitioning ?? false,
            SupportOrdering = topic.SupportOrdering ?? true,
        };

    /// <summary>Returns the subscription with every value set.</summary>
    /// <param name="subscription">The request.</param>
    public static SubscriptionDescription Fill(SubscriptionDescription subscription) =>
        FillReceivable(subscription) with
        {
            DeadLetteringOnFilterEvaluationExceptions = subscription.DeadLetteringOnFilterEvaluationExceptions ?? true,
        };

    private static T FillReceivable<T>(T entity)
        where T : ReceivableDescription =>
        (T)(FillCommon(entity) with
        {
            LockDuration = entity.LockDuration ?? TimeSpan.FromMinutes(1),
            MaxDeliveryCount = entity.MaxDeliveryCount ?? 10,
            RequiresSession = entity.RequiresSession ?? false,
            DeadLetteringOnMessageExpiration = entity.DeadLetteringOnMessageExpiration ?? false,
            ForwardTo = entity.ForwardTo is "" ? null : entity.ForwardTo,
            ForwardDeadLetteredMessagesTo = entity.ForwardDeadLetteredMessagesTo is "" ? null : entity.ForwardDeadLetteredMessagesTo,
        });

    private static T FillCommon<T>(T entity)
        where T : EntityDescription =>
        (T)(entity with
        {
            DefaultMessageTimeToLive = entity.DefaultMessageTimeToLive ?? TimeSpan.MaxValue,
            AutoDeleteOnIdle = entity.AutoDeleteOnIdle ?? TimeSpan.MaxValue,
            EnableBatchedOperations = entity.EnableBatchedOperations ?? true,
            Status = entity.Status ?? "Active",
        });
}
