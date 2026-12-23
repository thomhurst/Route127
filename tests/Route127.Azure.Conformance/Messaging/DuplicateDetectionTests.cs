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

    // The schedule call needs a number for the duplicate too. No source says what cancelling that number does.
    [Test]
    [Category("Unconfirmed")]
    public async Task Scheduled_and_direct_sends_with_one_id_are_duplicates(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.DuplicateDetectionQueue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        var time = DateTimeOffset.UtcNow.AddHours(1);
        await sender.SendMessageAsync(new ServiceBusMessage("direct") { MessageId = "a" }, ct);
        var duplicate = await sender.ScheduleMessageAsync(new ServiceBusMessage("scheduled") { MessageId = "a" }, time, ct);
        var scheduled = await sender.ScheduleMessageAsync(new ServiceBusMessage("scheduled") { MessageId = "b" }, time, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("direct") { MessageId = "b" }, ct);

        var stored = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1, ct);

        await Assert.That(stored.Select(message => (message.MessageId, message.Body.ToString(), message.State))).IsEquivalentTo(
            [("a", "direct", ServiceBusMessageState.Active), ("b", "scheduled", ServiceBusMessageState.Scheduled)]);
        await Assert.That(async () => await sender.CancelScheduledMessageAsync(duplicate, ct))
            .Throws<ServiceBusException>().And.Member(exception => exception.Reason, reason => reason.IsEqualTo(ServiceBusFailureReason.MessageNotFound));
        await sender.CancelScheduledMessageAsync(scheduled, ct);
    }

    // On a topic, no peek shows a scheduled message, so a later one with another id shows what arrived.
    [Test]
    [Category("Unconfirmed")]
    public async Task Scheduled_and_direct_sends_to_a_topic_with_one_id_are_duplicates(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.DuplicateDetectionTopic, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["topic"]);
        await sender.SendMessageAsync(new ServiceBusMessage("direct") { MessageId = "a" }, ct);
        await sender.CancelScheduledMessageAsync(
            await sender.ScheduleMessageAsync(new ServiceBusMessage("cancelled") { MessageId = "c" }, DateTimeOffset.UtcNow.AddHours(1), ct), ct);
        var time = DateTimeOffset.UtcNow.AddSeconds(3);
        var duplicate = await sender.ScheduleMessageAsync(new ServiceBusMessage("scheduled") { MessageId = "a" }, time, ct);
        await sender.ScheduleMessageAsync(new ServiceBusMessage("scheduled") { MessageId = "b" }, time, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("direct") { MessageId = "b" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("direct") { MessageId = "c" }, ct);

        await Assert.That(async () => await sender.CancelScheduledMessageAsync(duplicate, ct))
            .Throws<ServiceBusException>().And.Member(exception => exception.Reason, reason => reason.IsEqualTo(ServiceBusFailureReason.MessageNotFound));
        await sender.ScheduleMessageAsync(new ServiceBusMessage("end") { MessageId = "end" }, time.AddMilliseconds(500), ct);
        foreach (var subscription in new[] { "first", "second" })
        {
            await using var receiver = client.CreateReceiver(scope["topic"], subscription);
            await AssertNextAsync(receiver, "a", "direct", ct);
            await AssertNextAsync(receiver, "b", "scheduled", ct);
            await AssertNextAsync(receiver, "end", "end", ct);
        }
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
