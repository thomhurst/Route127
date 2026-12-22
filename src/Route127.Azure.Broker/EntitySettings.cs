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

    /// <summary>Whether consumers need the lock of a session.</summary>
    public bool RequiresSession => Description is ReceivableDescription { RequiresSession: true };
}
