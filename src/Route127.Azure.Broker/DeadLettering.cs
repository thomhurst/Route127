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

    /// <summary>The reason for a message that expired.</summary>
    /// <remarks>
    /// This and the description: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-dead-letter-queues. The
    /// description is provisional, see docs/compatibility.md.
    /// </remarks>
    public const string TimeToLiveExpired = "TTLExpiredException";

    /// <summary>The description for a message that expired.</summary>
    public const string TimeToLiveExpiredDescription = "The message expired and was dead-lettered.";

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

    /// <summary>The reason for a message whose header and properties are too large together.</summary>
    /// <remarks>This and the description: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-dead-letter-queues</remarks>
    public const string HeaderSizeExceeded = "HeaderSizeExceeded";

    /// <summary>The description for a message whose header and properties are too large together.</summary>
    public const string HeaderSizeExceededDescription = "The size quota for this stream exceeded the limit.";

    /// <summary>The most bytes of the header, both kinds of annotations, properties and application properties together.</summary>
    /// <remarks>
    /// Provisional, see docs/compatibility.md: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas
    /// </remarks>
    public const int MaxHeaderSize = 65_536;

    /// <summary>The description for a message that failed too often.</summary>
    /// <remarks>https://learn.microsoft.com/en-us/archive/blogs/servicebus/cross-post-abandon-with-reason</remarks>
    public static string DescribeMaxDeliveryCount(int maxDeliveryCount) =>
        string.Create(CultureInfo.InvariantCulture, $"Message could not be consumed after {maxDeliveryCount} delivery attempts.");

    /// <summary>Checks whether everything before the body of a message is larger than <see cref="MaxHeaderSize"/>.</summary>
    public static bool IsHeaderTooLarge(EncodedMessage message)
    {
        var sections = message.Sections;

        return sections.Header.Length + sections.DeliveryAnnotations.Length + sections.MessageAnnotations.Length
            + sections.Properties.Length + sections.ApplicationProperties.Length > MaxHeaderSize;
    }

    /// <summary>
    /// Returns a message with a reason and a description as application properties. Null adds none. If they cannot be added, the
    /// message stays as it is: it is dead-lettered without them, because it must not get lost.
    /// </summary>
    /// <remarks>Called without a lock.</remarks>
    /// <param name="message">The message.</param>
    /// <param name="reason">The reason, or null. Always one of the constants above, never text of a client.</param>
    /// <param name="description">The description, or null.</param>
    /// <param name="rewriter">Adds the properties.</param>
    /// <param name="log">Learns why the reason could not be added.</param>
    public static EncodedMessage AddReason(
        EncodedMessage message, string? reason, string? description, IMessageRewriter rewriter, ReasonLog log)
    {
        try
        {
            if (GetChanges(null, reason, description) is not { } changes)
            {
                return message;
            }

            var result = rewriter.Apply(message, changes);

            if (result.IsSuccess)
            {
                return result.Value;
            }

            log.Refused(reason, result.Error.Code);

            return message;
        }
        catch (Exception exception)
        {
            // Also called by timers, where an exception would end the process.
            log.Failed(exception, reason);

            return message;
        }
    }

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

        var count = changes?.Count ?? 0;
        var result = new PropertyChange[count + (reason is null ? 0 : 1) + (description is null ? 0 : 1)];
        for (var i = 0; i < count; i++)
        {
            result[i] = changes![i];
        }

        if (reason is not null)
        {
            result[count++] = CreateText(ReasonProperty, reason);
        }

        if (description is not null)
        {
            result[count] = CreateText(DescriptionProperty, description);
        }

        return result;
    }

    private static PropertyChange CreateText(string name, string value) =>
        new(name, IsSystem: false, IsRemoval: false, PropertyValue.FromString(value));
}
