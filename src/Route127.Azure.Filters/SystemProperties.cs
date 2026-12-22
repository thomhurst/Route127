using Route127.Azure.Broker;

namespace Route127.Azure.Filters;

/// <summary>The names that may follow <c>sys.</c>.</summary>
/// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-messages-payloads</remarks>
internal static class SystemProperties
{
    public const string ContentType = "ContentType";
    public const string CorrelationId = "CorrelationId";
    public const string Label = "Label";
    public const string MessageId = "MessageId";
    public const string PartitionKey = "PartitionKey";
    public const string ReplyTo = "ReplyTo";
    public const string ReplyToSessionId = "ReplyToSessionId";
    public const string ScheduledEnqueueTimeUtc = "ScheduledEnqueueTimeUtc";
    public const string SessionId = "SessionId";
    public const string TimeToLive = "TimeToLive";
    public const string To = "To";

    private const string Subject = "Subject";

    private static readonly string[] Names =
    [
        ContentType, CorrelationId, Label, MessageId, ReplyTo, ReplyToSessionId, SessionId, To,
        PartitionKey, "ViaPartitionKey", "DeadLetterSource",
        "DeliveryCount", "EnqueuedSequenceNumber", "SequenceNumber",
        "EnqueuedTimeUtc", "ExpiresAtUtc", "LockedUntilUtc", ScheduledEnqueueTimeUtc,
        TimeToLive, "LockToken",
    ];

    /// <summary>Finds the usual spelling of a name, which is compared without regard to case. <c>Subject</c> becomes <c>Label</c>.</summary>
    /// <remarks>Without a match, <paramref name="known"/> is empty.</remarks>
    public static bool TryGetName(ReadOnlySpan<char> name, out string known)
    {
        if (name.Equals(Subject, StringComparison.OrdinalIgnoreCase))
        {
            known = Label;

            return true;
        }

        foreach (var candidate in Names)
        {
            if (name.Equals(candidate, StringComparison.OrdinalIgnoreCase))
            {
                known = candidate;

                return true;
            }
        }

        known = "";

        return false;
    }

    /// <summary>Whether an action may set the property. The name has its usual spelling.</summary>
    public static bool IsSettable(string name) => name is ContentType or CorrelationId or Label or MessageId or PartitionKey
        or ReplyTo or ReplyToSessionId or ScheduledEnqueueTimeUtc or SessionId or TimeToLive or To;

    /// <summary>The type that a property has when an action sets it.</summary>
    public static PropertyValueKind GetSettableKind(string name) => name switch
    {
        TimeToLive => PropertyValueKind.TimeSpan,
        ScheduledEnqueueTimeUtc => PropertyValueKind.DateTime,
        _ => PropertyValueKind.String,
    };
}
