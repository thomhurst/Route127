using Route127.Azure.Broker;

namespace Route127.Azure;

/// <summary>The values that a message must have to match a rule. Null means that the value is not compared.</summary>
public sealed class CorrelationRuleOptions
{
    internal CorrelationRuleOptions()
    {
    }

    /// <summary>The correlation id.</summary>
    public string? CorrelationId { get; set; }

    /// <summary>The message id.</summary>
    public string? MessageId { get; set; }

    /// <summary>The address that the message is sent to.</summary>
    public string? To { get; set; }

    /// <summary>The address for replies.</summary>
    public string? ReplyTo { get; set; }

    /// <summary>The subject, which older clients call the label.</summary>
    public string? Subject { get; set; }

    /// <summary>The session id.</summary>
    public string? SessionId { get; set; }

    /// <summary>The session id for replies.</summary>
    public string? ReplyToSessionId { get; set; }

    /// <summary>The content type.</summary>
    public string? ContentType { get; set; }

    /// <summary>
    /// The application properties. A value is a string, a boolean, an <see cref="int"/>, a <see cref="long"/>, a
    /// <see cref="double"/>, a <see cref="DateTimeOffset"/>, a UTC <see cref="DateTime"/>, a <see cref="TimeSpan"/>, a
    /// <see cref="Guid"/> or a <see cref="Uri"/>.
    /// </summary>
    public IDictionary<string, object> ApplicationProperties { get; } = new Dictionary<string, object>(StringComparer.Ordinal);

    internal CorrelationFilter ToFilter() => new()
    {
        CorrelationId = CorrelationId,
        MessageId = MessageId,
        To = To,
        ReplyTo = ReplyTo,
        Label = Subject,
        SessionId = SessionId,
        ReplyToSessionId = ReplyToSessionId,
        ContentType = ContentType,
        Properties = ApplicationProperties.Count == 0
            ? null
            : ApplicationProperties.ToDictionary(property => property.Key, property => ToValue(property.Key, property.Value), StringComparer.Ordinal),
    };

    private static PropertyValue ToValue(string name, object value) => value switch
    {
        string text => PropertyValue.FromString(text),
        bool boolean => PropertyValue.FromBoolean(boolean),
        int number => PropertyValue.FromInt32(number),
        long number => PropertyValue.FromInt64(number),
        double number => PropertyValue.FromDouble(number),
        DateTimeOffset time => PropertyValue.FromDateTime(time),
        DateTime { Kind: DateTimeKind.Utc } time => PropertyValue.FromDateTime(time),
        TimeSpan duration => PropertyValue.FromTimeSpan(duration),
        Guid id => PropertyValue.FromGuid(id),
        Uri uri => PropertyValue.FromUri(uri),
        _ => throw new ArgumentException(
            $"The application property '{name}' has a value that a correlation filter cannot compare. See the documentation of {nameof(ApplicationProperties)}."),
    };
}
