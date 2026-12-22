using System.Globalization;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>Reads the application properties that a client changes when it settles a message.</summary>
/// <remarks>For every way to settle, so that the result does not depend on the link that a client uses.</remarks>
internal static class PropertyChangeReader
{
    // Our own limit. Applying the changes compares each one with every property of the message.
    private const int MaxChanges = 1_000;

    /// <summary>Returns the changes in their order. A null value sets the property to null.</summary>
    /// <param name="encoded">One valid encoded value.</param>
    /// <param name="error">The reason why the value is refused, or null. Contains no values from the client.</param>
    public static List<PropertyChange>? Read(ReadOnlySpan<byte> encoded, out string? error)
    {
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

        var changes = new List<PropertyChange>(map.Count);
        while (map.MoveNext())
        {
            // The keys are strings in a request, and symbols in the outcome of a delivery.
            var key = new AmqpReader(map.Key);
            if (key.PeekType() is not (AmqpType.String or AmqpType.Symbol))
            {
                error = "The name of a property is not a string.";
                return null;
            }

            changes.Add(new PropertyChange(
                key.ReadString(), IsSystem: false, IsRemoval: false, PropertyValueCodec.ReadExact(map.Value)));
        }

        error = null;
        return changes;
    }
}
