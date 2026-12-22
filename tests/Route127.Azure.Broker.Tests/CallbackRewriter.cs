namespace Route127.Azure.Broker.Tests;

/// <summary>Returns a new message with the same content, after running code of the test.</summary>
internal sealed class CallbackRewriter : IMessageRewriter
{
    public Action OnApply { get; set; } = () => { };

    public int Calls { get; private set; }

    public EncodedMessage Apply(EncodedMessage message, IReadOnlyList<PropertyChange> changes)
    {
        Calls++;
        OnApply();

        return new EncodedMessage(message.Bytes, message.Sections);
    }
}
