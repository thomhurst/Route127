// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/test_queues.py (test_queue_message_duplicate_detection)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

// Each test ends with a message that has another id. When it arrives next, nothing was stored for the duplicates before it.
// Unless a test names another source, its expected result comes from
// https://learn.microsoft.com/en-us/azure/service-bus-messaging/duplicate-detection
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class DuplicateDetectionTests(Route127Session broker)
{
    private static readonly ServiceBusReceiverOptions ReceiveAndDelete = new() { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete };

    // The original waits 5 seconds for more messages instead.
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_queues.py#L1802-L1830
    [Test]
    public async Task Five_sends_with_one_id_give_one_message(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.DuplicateDetectionQueue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        var id = Guid.NewGuid().ToString();
        for (var i = 0; i < 5; i++)
        {
            await sender.SendMessageAsync(new ServiceBusMessage($"{i}") { MessageId = id }, ct);
        }

        await sender.SendMessageAsync(new ServiceBusMessage("end") { MessageId = "end" }, ct);

        await using var receiver = client.CreateReceiver(scope["queue"]);
        await AssertNextAsync(receiver, id, "0", ct);
        await AssertNextAsync(receiver, "end", "end", ct);
    }

    [Test]
    public async Task Duplicate_after_the_first_message_was_completed_is_ignored(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.DuplicateDetectionQueue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        await sender.SendMessageAsync(new ServiceBusMessage("first") { MessageId = "id" }, ct);
        await AssertNextAsync(receiver, "id", "first", ct);

        await sender.SendMessageAsync(new ServiceBusMessage("second") { MessageId = "id" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("end") { MessageId = "end" }, ct);

        await AssertNextAsync(receiver, "end", "end", ct);
    }

    // No source says that the other messages of the batch are stored.
    [Test]
    [Category("Unconfirmed")]
    public async Task Duplicate_inside_a_batch_is_ignored_and_the_rest_is_stored(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.DuplicateDetectionQueue, ct);
        await using var client = broker.CreateClient();
        ServiceBusMessage[] messages = [new("1") { MessageId = "a" }, new("2") { MessageId = "b" }, new("3") { MessageId = "a" }, new("4") { MessageId = "c" }];

        await client.CreateSender(scope["queue"]).SendMessagesAsync(messages, ct);

        var received = await client.CreateReceiver(scope["queue"], ReceiveAndDelete).ReceiveManyAsync(3, ct);
        await MessagingExtensions.AssertSameAsync(received, [messages[0], messages[1], messages[3]]);
    }

    [Test]
    public async Task Each_subscription_gets_one_copy(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.DuplicateDetectionTopic, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["topic"]);
        await sender.SendMessageAsync(new ServiceBusMessage("first") { MessageId = "id" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("second") { MessageId = "id" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("end") { MessageId = "end" }, ct);

        foreach (var subscription in new[] { "first", "second" })
        {
            await using var receiver = client.CreateReceiver(scope["topic"], subscription);
            await AssertNextAsync(receiver, "id", "first", ct);
            await AssertNextAsync(receiver, "end", "end", ct);
        }
    }

    private static async Task AssertNextAsync(ServiceBusReceiver receiver, string id, string body, CancellationToken ct)
    {
        var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That((message.MessageId, message.Body.ToString())).IsEqualTo((id, body));
        await receiver.CompleteMessageAsync(message, ct);
    }
}
