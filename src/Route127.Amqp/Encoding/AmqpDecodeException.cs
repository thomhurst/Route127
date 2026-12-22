namespace Route127.Amqp;

/// <summary>
/// Reports bytes that are not valid AMQP or do not have the expected type. The message gives a short reason and never
/// includes content from the input, so it is safe to log and to send to the peer.
/// </summary>
public sealed class AmqpDecodeException : Exception
{
    /// <summary>Creates the exception.</summary>
    /// <param name="reason">A short reason without any content from the input.</param>
    public AmqpDecodeException(string reason)
        : base(reason)
    {
    }
}
