namespace Route127.Azure.Broker;

/// <summary>
/// The settings of an entity at one moment. An update replaces the whole object, so a reader never sees half of a change.
/// </summary>
internal sealed class EntitySettings
{
    /// <summary>Creates the settings from a description that has every value set.</summary>
    public EntitySettings(EntityDescription description)
    {
        Description = description;

        // A disabled subscription still collects the messages of its topic.
        // https://learn.microsoft.com/en-us/azure/service-bus-messaging/entity-suspend
        CanSend = description.Status is "Active" or "ReceiveDisabled"
            || (description is SubscriptionDescription && description.Status is "Disabled");
        CanReceive = description.Status is "Active" or "SendDisabled";
        if (description is ReceivableDescription { LockDuration: { } lockDuration, MaxDeliveryCount: { } maxDeliveryCount })
        {
            LockDuration = lockDuration;
            MaxDeliveryCount = maxDeliveryCount;
        }

        DefaultMessageTimeToLive = description.DefaultMessageTimeToLive ?? TimeSpan.MaxValue;
        DeadLettersExpired = description is ReceivableDescription { DeadLetteringOnMessageExpiration: true };
        if (description is ReceivableDescription receivable)
        {
            ForwardTo = GetTarget(receivable.ForwardTo);
            ForwardDeadLetteredMessagesTo = GetTarget(receivable.ForwardDeadLetteredMessagesTo);
        }

        IdleTimeout = ForwardTo is null && description.AutoDeleteOnIdle < TimeSpan.MaxValue ? description.AutoDeleteOnIdle : null;
        RequiresSession = description is ReceivableDescription { RequiresSession: true };
        DuplicateDetectionWindow = description switch
        {
            QueueDescription { RequiresDuplicateDetection: true } queue => queue.DuplicateDetectionHistoryTimeWindow,
            TopicDescription { RequiresDuplicateDetection: true } topic => topic.DuplicateDetectionHistoryTimeWindow,
            _ => null,
        };
        MaxSizeInBytes = 1024 * 1024 * description switch
        {
            QueueDescription queue => queue.MaxSizeInMegabytes ?? 0,
            TopicDescription topic => topic.MaxSizeInMegabytes ?? 0,
            _ => 0,
        };
        MaxMessageSizeInBytes = 1024 * description switch
        {
            QueueDescription queue => queue.MaxMessageSizeInKilobytes ?? 0,
            TopicDescription topic => topic.MaxMessageSizeInKilobytes ?? 0,
            _ => 0,
        };
    }

    /// <summary>The description, with every value set.</summary>
    public EntityDescription Description { get; }

    /// <summary>Whether the status lets messages in.</summary>
    public bool CanSend { get; }

    /// <summary>Whether the status lets messages out.</summary>
    public bool CanReceive { get; }

    /// <summary>How long a message stays locked. Zero for a topic.</summary>
    public TimeSpan LockDuration { get; }

    /// <summary>The number of failed deliveries after which a message is dead-lettered. Zero for a topic.</summary>
    public int MaxDeliveryCount { get; }

    /// <summary>The time-to-live of messages that set none, and the longest that a message can have.</summary>
    public TimeSpan DefaultMessageTimeToLive { get; }

    /// <summary>Whether expired messages are dead-lettered instead of removed. False for a topic.</summary>
    public bool DeadLettersExpired { get; }

    /// <summary>The name of the queue or topic that gets every message, or null.</summary>
    public string? ForwardTo { get; }

    /// <summary>The name of the queue or topic that gets every dead-lettered message, or null.</summary>
    public string? ForwardDeadLetteredMessagesTo { get; }

    /// <summary>
    /// How long nobody may use the entity before it is deleted. Null when it is never deleted, as one that forwards its messages.
    /// </summary>
    public TimeSpan? IdleTimeout { get; }

    /// <summary>Whether consumers need the lock of a session.</summary>
    public bool RequiresSession { get; }

    /// <summary>How long message ids are remembered. Null when the entity does not look for duplicates.</summary>
    public TimeSpan? DuplicateDetectionWindow { get; }

    /// <summary>The size limit of the whole entity. Zero for a subscription, whose topic has it.</summary>
    public long MaxSizeInBytes { get; }

    /// <summary>The size limit of one message. Zero for a subscription, whose topic has it.</summary>
    public long MaxMessageSizeInBytes { get; }

    // Validation has already refused a value that is not a name or a URI.
    private static string? GetTarget(string? value) =>
        !string.IsNullOrEmpty(value) && EntityPath.TryGetForwardingTarget(value, out var name) ? name : null;
}
