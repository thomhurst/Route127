using Route127.Amqp;

namespace Route127.Bench.Load.Raw;

/// <summary>The server refused something, with an AMQP error.</summary>
/// <param name="condition">The error condition, for example <c>amqp:not-found</c>. Null when the server gave none.</param>
internal sealed class RawAmqpException(string? condition, string message) : InvalidOperationException(message)
{
    public string? Condition { get; } = condition;

    /// <summary>Says for both raw targets whether an error means that the server lacks a feature or an entity.</summary>
    public static bool IsUnsupported(Exception exception) =>
        exception is NotSupportedException or RawAmqpException { Condition: "amqp:not-found" or "amqp:not-implemented" };

    /// <param name="what">What the server did, for example "The server closed a link".</param>
    /// <param name="encodedError">The encoded error, or empty.</param>
    public static RawAmqpException Create(string what, ReadOnlySpan<byte> encodedError)
    {
        if (encodedError.IsEmpty)
        {
            return new RawAmqpException(null, $"{what} without an error.");
        }

        var error = AmqpError.Decode(encodedError);
        var condition = System.Text.Encoding.ASCII.GetString(error.Condition);
        return new RawAmqpException(condition, $"{what} with {condition}: {System.Text.Encoding.UTF8.GetString(error.Description.Value)}");
    }

    /// <summary>Returns null for <c>accepted</c>, and an error for every other outcome.</summary>
    public static RawAmqpException? FromOutcome(string what, ReadOnlySpan<byte> state)
    {
        var descriptor = state.IsEmpty ? 0 : AmqpDescriptor.Peek(state).Code;
        return descriptor switch
        {
            AmqpDescriptor.Accepted => null,
            AmqpDescriptor.Rejected => Create($"The server rejected {what}", AmqpRejected.Decode(state).Error),
            _ => new RawAmqpException(null, $"The server answered {what} with the unexpected outcome 0x{descriptor:x}."),
        };
    }
}
