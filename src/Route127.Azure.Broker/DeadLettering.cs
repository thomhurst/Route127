using System.Globalization;

namespace Route127.Azure.Broker;

/// <summary>A message that is on its way to the dead-letter subqueue. No consumer can receive it meanwhile.</summary>
/// <param name="SequenceNumber">Its number in the entity that it leaves.</param>
/// <param name="Message">The message.</param>
/// <param name="MaxDeliveryCount">The limit that it reached.</param>
internal readonly record struct ExhaustedMessage(long SequenceNumber, EncodedMessage Message, int MaxDeliveryCount);

/// <summary>The names and texts that explain why a message was dead-lettered.</summary>
internal static class DeadLettering
{
    /// <summary>The application property with the reason.</summary>
    /// <remarks>
    /// Both names: https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpMessageConstants.cs#L32-L39
    /// </remarks>
    public const string ReasonProperty = "DeadLetterReason";

    /// <summary>The application property with the description.</summary>
    public const string DescriptionProperty = "DeadLetterErrorDescription";

    /// <summary>The reason for a message that failed too often.</summary>
    /// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-dead-letter-queues</remarks>
    public const string MaxDeliveryCountExceeded = "MaxDeliveryCountExceeded";

    /// <summary>The reason for a message without a session id in a subscription that requires sessions.</summary>
    /// <remarks>This and the description: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-dead-letter-queues</remarks>
    public const string SessionIdIsNull = "Session ID is null";

    /// <summary>The description for a message without a session id in a subscription that requires sessions.</summary>
    public const string SessionIdIsNullDescription = "Session enabled entity doesn't allow a message whose session identifier is null.";

    /// <summary>The reason for a message that a rule could not be evaluated for, also when its action failed.</summary>
    /// <remarks>
    /// Provisional: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-messaging-exceptions names the
    /// exception, but not the value of the property.
    /// </remarks>
    public const string FilterException = "FilterException";

    /// <summary>The description for a message that failed too often.</summary>
    /// <remarks>https://learn.microsoft.com/en-us/archive/blogs/servicebus/cross-post-abandon-with-reason</remarks>
    public static string DescribeMaxDeliveryCount(int maxDeliveryCount) =>
        string.Create(CultureInfo.InvariantCulture, $"Message could not be consumed after {maxDeliveryCount} delivery attempts.");

    /// <summary>
    /// Adds the reason and the description to the changes of a client. Returns null when nothing changes. A null reason or
    /// description adds no property.
    /// </summary>
    public static IReadOnlyList<PropertyChange>? GetChanges(IReadOnlyList<PropertyChange>? changes, string? reason, string? description)
    {
        if (reason is null && description is null)
        {
            return changes is { Count: > 0 } ? changes : null;
        }

        var result = new List<PropertyChange>(changes ?? []);
        AddText(result, ReasonProperty, reason);
        AddText(result, DescriptionProperty, description);

        return result;
    }

    private static void AddText(List<PropertyChange> changes, string name, string? value)
    {
        if (value is not null)
        {
            changes.Add(new PropertyChange(name, IsSystem: false, IsRemoval: false, PropertyValue.FromString(value)));
        }
    }
}
