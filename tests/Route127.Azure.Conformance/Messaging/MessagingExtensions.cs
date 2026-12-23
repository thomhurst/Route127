using Azure.Messaging.ServiceBus;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>Steps that many messaging tests share.</summary>
internal static class MessagingExtensions
{
    /// <summary>
    /// How long <see cref="ReceiveManyAsync"/> waits for the next message. It only ends a test that would wait forever.
    /// </summary>
    private static readonly TimeSpan NextMessageLimit = TimeSpan.FromMinutes(5);

    /// <summary>Sends messages with different ids and bodies, in one batch, and returns them.</summary>
    public static async Task<IReadOnlyList<ServiceBusMessage>> SendManyAsync(
        this ServiceBusSender sender, int count, CancellationToken cancellationToken)
    {
        var messages = new ServiceBusMessage[count];
        for (var i = 0; i < count; i++)
        {
            messages[i] = new ServiceBusMessage($"body {i}") { MessageId = Guid.NewGuid().ToString() };
        }

        await sender.SendMessagesAsync(messages, cancellationToken);

        return messages;
    }

    /// <summary>
    /// Receives until there are <paramref name="count"/> messages. Fails when no message arrives for
    /// <paramref name="nextMessageLimit"/>, which is 5 minutes by default.
    /// </summary>
    /// <remarks>
    /// The messages can be in another order than in the queue when <paramref name="receiver"/> uses peek-lock without
    /// prefetch, unless it is a session receiver. A receive call returns 20 ms after its first message, also with fewer
    /// messages than it asked for:
    /// https://github.com/Azure/azure-sdk-for-net/blob/Azure.Messaging.ServiceBus_7.21.0/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpReceiver.cs#L508-L512
    /// The client then releases a message that arrives before the next call, and gets the messages behind it first:
    /// https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/ReceivingAmqpLink.cs#L566-L619
    /// A test that depends on the order sets <see cref="ServiceBusReceiverOptions.PrefetchCount"/>, so that the client keeps
    /// such a message for the next call. The count has to cover every delivery that the receiver gets, also those after an
    /// abandon, because the client asks for more only after it has settled two thirds of that count:
    /// https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/AmqpLink.cs#L772-L798
    /// A test that then checks that nothing else arrives, without settling the messages first, needs a count of at least one
    /// more. Otherwise the client has no credit left, and the check passes even when the entity has another message.
    /// </remarks>
    public static async Task<IReadOnlyList<ServiceBusReceivedMessage>> ReceiveManyAsync(
        this ServiceBusReceiver receiver, int count, CancellationToken cancellationToken, TimeSpan? nextMessageLimit = null)
    {
        var limit = nextMessageLimit ?? NextMessageLimit;
        var messages = new List<ServiceBusReceivedMessage>(count);
        using var end = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        end.CancelAfter(limit);
        try
        {
            while (messages.Count < count)
            {
                var received = await receiver.ReceiveMessagesAsync(count - messages.Count, cancellationToken: end.Token);
                if (received.Count > 0)
                {
                    messages.AddRange(received);
                    end.CancelAfter(limit);
                }
            }
        }
        catch (OperationCanceledException) when (end.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"Received {messages.Count} of {count} messages from {receiver.EntityPath}, and then none for {limit}. "
                + $"The sequence numbers are [{string.Join(", ", messages.Select(message => message.SequenceNumber))}].");
        }

        return messages;
    }

    /// <summary>Checks that the messages arrived in the order in which they were sent.</summary>
    public static async Task AssertSameAsync(IEnumerable<ServiceBusReceivedMessage> received, IEnumerable<ServiceBusMessage> sent)
    {
        await Assert.That(received.Select(message => $"{message.MessageId} {message.Body}"))
            .IsEquivalentTo(sent.Select(message => $"{message.MessageId} {message.Body}"), TUnit.Assertions.Enums.CollectionOrdering.Matching);
    }
}
