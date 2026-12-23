namespace Route127.Azure.Broker.Tests;

/// <summary>Returns a new message with the same content, after running code of the test.</summary>
internal sealed class CallbackRewriter : IMessageRewriter
{
    public Action OnApply { get; set; } = () => { };

    /// <summary>When set to a failure, the result of every call.</summary>
    public BrokerError Error { get; set; }

    /// <summary>Returned for every message, unless there is an error. Null returns a copy of the message.</summary>
    public EncodedMessage? Result { get; set; }

    public int Calls { get; private set; }

    public BrokerResult<EncodedMessage> Apply(EncodedMessage message, IReadOnlyList<PropertyChange> changes)
    {
        Calls++;
        OnApply();

        return new BrokerResult<EncodedMessage>(
            Error, Error.IsSuccess ? Result ?? new EncodedMessage(message.Bytes, message.Sections) : null);
    }
}
