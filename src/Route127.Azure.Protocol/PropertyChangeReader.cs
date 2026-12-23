using System.Globalization;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>Reads the application properties that a client changes when it settles a message.</summary>
/// <remarks>For every way to settle, so that the result does not depend on the link that a client uses.</remarks>
internal static class PropertyChangeReader
{
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpMessageConstants.cs#L32-L39
    private static ReadOnlySpan<byte> ReasonProperty => "DeadLetterReason"u8;

    private static ReadOnlySpan<byte> DescriptionProperty => "DeadLetterErrorDescription"u8;

    // Our own limit. Applying the changes compares each one with every property of the message.
    private const int MaxChanges = 1_000;

    /// <summary>Returns the changes in their order, or null when there are none. A null value sets the property to null.</summary>
    /// <param name="encoded">One valid encoded value.</param>
    /// <param name="error">The reason why the value is refused, or null. Contains no values from the client.</param>
    public static List<PropertyChange>? Read(ReadOnlySpan<byte> encoded, out string? error) =>
        Read(encoded, takesTexts: false, out _, out _, out error);

    /// <summary>
    /// Reads the changes of a client that dead-letters a message. The reason and the description are not among them. A value of
    /// another type stays a change, because that keeps its type.
    /// </summary>
    /// <param name="encoded">One valid encoded value.</param>
    /// <param name="reason">The text of the reason, or null.</param>
    /// <param name="description">The text of the description, or null.</param>
    /// <param name="error">The reason why the value is refused, or null. Contains no values from the client.</param>
    public static List<PropertyChange>? ReadDeadLetter(
        ReadOnlySpan<byte> encoded, out string? reason, out string? description, out string? error) =>
        Read(encoded, takesTexts: true, out reason, out description, out error);

    private static List<PropertyChange>? Read(
        ReadOnlySpan<byte> encoded, bool takesTexts, out string? reason, out string? description, out string? error)
    {
        reason = null;
        description = null;
        if (new AmqpReader(encoded).PeekType() != AmqpType.Map)
        {
            error = "The value is not a map.";
            return null;
        }

        var map = new AmqpMapReader(encoded);
        if (map.Count > MaxChanges)
        {
            error = string.Create(CultureInfo.InvariantCulture, $"The map has more than {MaxChanges} properties.");
            return null;
        }

        List<PropertyChange>? changes = null;
        var remaining = map.Count;
        while (map.MoveNext())
        {
            // The keys are strings in a request, and symbols in the outcome of a delivery.
            var key = new AmqpReader(map.Key);
            if (key.PeekType() is not (AmqpType.String or AmqpType.Symbol))
            {
                error = "The name of a property is not a string.";
                return null;
            }

            remaining--;
            if (takesTexts && new AmqpReader(map.Value).PeekType() == AmqpType.String)
            {
                // Only the first of several equal names.
                if (reason is null && map.KeyEquals(ReasonProperty))
                {
                    reason = new AmqpReader(map.Value).ReadString();
                    continue;
                }

                if (description is null && map.KeyEquals(DescriptionProperty))
                {
                    description = new AmqpReader(map.Value).ReadString();
                    continue;
                }
            }

            changes ??= new List<PropertyChange>(remaining + 1);
            changes.Add(new PropertyChange(
                key.ReadString(), IsSystem: false, IsRemoval: false, PropertyValueCodec.ReadExact(map.Value)));
        }

        error = null;
        return changes;
    }
}
