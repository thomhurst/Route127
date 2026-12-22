using Azure.Messaging.ServiceBus;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>Steps that many messaging tests share.</summary>
internal static class MessagingExtensions
{
    /// <summary>Sends messages with different ids and bodies, one at a time, and returns them.</summary>
    /// <remarks>The tests of the SDK send batches, which need https://github.com/thomhurst/Route127/issues/17.</remarks>
    public static async Task<IReadOnlyList<ServiceBusMessage>> SendManyAsync(
        this ServiceBusSender sender, int count, CancellationToken cancellationToken)
    {
        var messages = new ServiceBusMessage[count];
        for (var i = 0; i < count; i++)
        {
            messages[i] = new ServiceBusMessage($"body {i}") { MessageId = Guid.NewGuid().ToString() };
            await sender.SendMessageAsync(messages[i], cancellationToken);
        }

        return messages;
    }

    /// <summary>Receives until there are <paramref name="count"/> messages. The token of the test ends the wait.</summary>
    public static async Task<IReadOnlyList<ServiceBusReceivedMessage>> ReceiveManyAsync(
        this ServiceBusReceiver receiver, int count, CancellationToken cancellationToken)
    {
        var messages = new List<ServiceBusReceivedMessage>(count);
        while (messages.Count < count)
        {
            messages.AddRange(await receiver.ReceiveMessagesAsync(count - messages.Count, cancellationToken: cancellationToken));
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
