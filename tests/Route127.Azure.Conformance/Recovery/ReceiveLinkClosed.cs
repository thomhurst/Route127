using System.Diagnostics.Tracing;
using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Recovery;

/// <summary>
/// Shows when a receiver has noticed that its link is gone. Create it before the fault. A new connection does not show this,
/// because the client marks the connection as closed first, and then closes its links one after the other:
/// https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/AmqpConnection.cs#L296-L320
/// The client logs the event after the state of the link has changed, so it does not use that link again:
/// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpReceiver.cs#L1726-L1754
/// </summary>
internal sealed class ReceiveLinkClosed(ServiceBusReceiver receiver) : EventListener
{
    private readonly string _identifier = receiver.Identifier;
    private readonly TaskCompletionSource _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Waits for the event. The limit only stops a test that hangs, for example when the SDK renames the event.</summary>
    public Task WaitAsync(CancellationToken cancellationToken) =>
        Eventually.CompletesAsync(_closed.Task, cancellationToken, taskText: "the event ReceiveLinkClosedCore of the SDK");

    protected override void OnEventSourceCreated(EventSource eventSource)
    {
        if (eventSource.Name == "Azure-Messaging-ServiceBus")
        {
            EnableEvents(eventSource, EventLevel.Informational);
        }
    }

    protected override void OnEventWritten(EventWrittenEventArgs eventData)
    {
        // The first value is the identifier of the receiver. Other tests write to the same source.
        if (eventData.EventName == "ReceiveLinkClosedCore" && eventData.Payload is [string identifier, ..] && identifier == _identifier)
        {
            _closed.TrySetResult();
        }
    }
}
