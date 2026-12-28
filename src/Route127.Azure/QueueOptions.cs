using Route127.Azure.Broker;

namespace Route127.Azure;

/// <summary>The settings of a queue. Null means the default of Azure Service Bus.</summary>
public sealed class QueueOptions
{
    internal QueueOptions()
    {
    }

    /// <summary>How long a message or session stays locked, at most 5 minutes. The default is 1 minute.</summary>
    public TimeSpan? LockDuration { get; set; }

    /// <summary>The number of deliveries after which a message is dead-lettered. The default is 10.</summary>
    public int? MaxDeliveryCount { get; set; }

    /// <summary>Whether every message must belong to a session.</summary>
    public bool RequiresSession { get; set; }

    /// <summary>
    /// The time-to-live of messages that set none, and the longest that a message can have. By default, messages do not expire.
    /// </summary>
    public TimeSpan? DefaultMessageTimeToLive { get; set; }

    /// <summary>Whether expired messages are dead-lettered instead of removed.</summary>
    public bool DeadLetteringOnMessageExpiration { get; set; }

    /// <summary>The queue or topic that messages are forwarded to. It must exist or be added too. The default is none.</summary>
    public string? ForwardTo { get; set; }

    /// <summary>The queue or topic that dead-lettered messages are forwarded to. It must exist or be added too. The default is none.</summary>
    public string? ForwardDeadLetteredMessagesTo { get; set; }

    /// <summary>How long the queue can be idle before it is deleted, at least 5 minutes. By default, it is never deleted.</summary>
    public TimeSpan? AutoDeleteOnIdle { get; set; }

    /// <summary>The size limit of the queue. The default is 1024 MB.</summary>
    public long? MaxSizeInMegabytes { get; set; }

    /// <summary>
    /// The size limit of one message, at most 1024 KB. The default is 256 KB. In <see cref="Route127Tier.Premium"/>, it is at most
    /// 102,400 KB, and the default is 1024 KB.
    /// </summary>
    public long? MaxMessageSizeInKilobytes { get; set; }

    /// <summary>Whether a message with a repeated message id is dropped.</summary>
    public bool RequiresDuplicateDetection { get; set; }

    /// <summary>How long a message id is remembered. The default is 10 minutes.</summary>
    public TimeSpan? DuplicateDetectionHistoryTimeWindow { get; set; }

    internal QueueDescription ToDescription(string name) => new(name)
    {
        LockDuration = LockDuration,
        MaxDeliveryCount = MaxDeliveryCount,
        RequiresSession = RequiresSession,
        DefaultMessageTimeToLive = DefaultMessageTimeToLive,
        DeadLetteringOnMessageExpiration = DeadLetteringOnMessageExpiration,
        ForwardTo = ForwardTo,
        ForwardDeadLetteredMessagesTo = ForwardDeadLetteredMessagesTo,
        AutoDeleteOnIdle = AutoDeleteOnIdle,
        MaxSizeInMegabytes = MaxSizeInMegabytes,
        MaxMessageSizeInKilobytes = MaxMessageSizeInKilobytes,
        RequiresDuplicateDetection = RequiresDuplicateDetection,
        DuplicateDetectionHistoryTimeWindow = DuplicateDetectionHistoryTimeWindow,
    };
}
