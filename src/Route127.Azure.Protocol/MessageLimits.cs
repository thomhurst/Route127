using System.Globalization;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>The limits on the parts of one message. docs/compatibility.md lists what is not confirmed about them.</summary>
/// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas</remarks>
internal static class MessageLimits
{
    /// <summary>
    /// The most characters in a message id, session id or partition key. A message id that is binary can have this many bytes.
    /// </summary>
    public const int MaxIdentifierLength = 128;

    /// <summary>The most pairs in a map that the codec can read.</summary>
    public const int MaxPairs = AmqpLimits.MaxElements / 2;

    /// <summary>
    /// The most message annotations from a sender. The rest is for those that the broker adds. Delivery annotations have the
    /// same limit.
    /// </summary>
    public const int MaxAnnotations = MaxPairs - MessageEncoder.MaxAddedAnnotations - MessageRewriter.MaxAddedAnnotations;

    /// <summary>The most application properties from a sender. The rest is for those that the broker adds.</summary>
    public const int MaxApplicationProperties =
        MaxPairs - MessageRewriter.MaxAddedApplicationProperties - MessageRewriter.MaxDeadLetterProperties;

    /// <summary>Checks the identifiers of a message.</summary>
    /// <param name="messageIdLength">The length of the message id, in characters or bytes.</param>
    /// <param name="sessionId">The session id, or null.</param>
    /// <param name="partitionKey">The partition key, or null.</param>
    public static MessageDecodeError CheckIdentifiers(int messageIdLength, string? sessionId, string? partitionKey)
    {
        if (messageIdLength > MaxIdentifierLength)
        {
            return TooLong("message id");
        }

        if (sessionId?.Length > MaxIdentifierLength)
        {
            return TooLong("session id");
        }

        if (partitionKey?.Length > MaxIdentifierLength)
        {
            return TooLong("partition key");
        }

        return sessionId is not null && partitionKey is not null && !string.Equals(sessionId, partitionKey, StringComparison.Ordinal)
            ? MessageDecodeError.Refused(BrokerErrorCode.NotAllowed, "The partition key must be equal to the session id when both are set.")
            : default;
    }

    /// <summary>Checks the number of message annotations, without those that the decoder drops.</summary>
    public static MessageDecodeError CheckAnnotations(int count) =>
        count > MaxAnnotations ? TooMany("message annotations", MaxAnnotations) : default;

    /// <summary>Checks the number of delivery annotations, without those that the decoder drops.</summary>
    public static MessageDecodeError CheckDeliveryAnnotations(int count) =>
        count > MaxAnnotations ? TooMany("delivery annotations", MaxAnnotations) : default;

    /// <summary>Checks the number of application properties.</summary>
    public static MessageDecodeError CheckApplicationProperties(int count) =>
        count > MaxApplicationProperties ? TooMany("application properties", MaxApplicationProperties) : default;

    private static MessageDecodeError TooLong(string name) => MessageDecodeError.Refused(
        BrokerErrorCode.ArgumentOutOfRange,
        string.Create(CultureInfo.InvariantCulture, $"The {name} is longer than {MaxIdentifierLength} characters."));

    private static MessageDecodeError TooMany(string items, int limit) => MessageDecodeError.Refused(
        BrokerErrorCode.InvalidArgument,
        string.Create(CultureInfo.InvariantCulture, $"The message has more than {limit} {items}."));
}
