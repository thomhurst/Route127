using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

// Microsoft's JavaScript sample for its emulator sends a message without an id and completes it, and the JavaScript SDK cannot
// complete a message that is received without one. So the service must add an id:
// https://github.com/Azure/azure-service-bus-emulator-installer/blob/c2791685c540ac74a06416fa1280db2872f6ba17/Sample-Code-Snippets/JS/azure-service-bus-emulator-node-sample/sample-send-receive.js
// https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/src/core/autoLockRenewer.ts
/// <summary>A message that is sent without an id is received with a new one. The .NET SDK does not set an id by itself.</summary>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class MissingMessageIdTests(Route127Session broker)
{
    [Test]
    public async Task Single_messages_get_different_ids(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        await using var receiver = client.CreateReceiver(scope["queue"]);

        await sender.SendMessageAsync(new ServiceBusMessage("first"), ct);
        await sender.SendMessageAsync(new ServiceBusMessage("second") { Subject = "subject", CorrelationId = "correlation" }, ct);

        var peeked = await receiver.PeekMessagesAsync(2, fromSequenceNumber: 1, ct);
        var received = await receiver.ReceiveManyAsync(2, ct);
        await AssertDifferentIdsAsync(received);
        await Assert.That(received.Select(message => message.MessageId)).IsEquivalentTo(peeked.Select(message => message.MessageId));
        await Assert.That((received[1].Body.ToString(), received[1].Subject, received[1].CorrelationId))
            .IsEqualTo(("second", "subject", "correlation"));
    }

    [Test]
    public async Task Id_stays_the_same_when_a_message_is_delivered_again(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendMessageAsync(new ServiceBusMessage("body"), ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);

        var first = await receiver.ReceiveMessageAsync(cancellationToken: ct);
        await receiver.AbandonMessageAsync(first, cancellationToken: ct);
        var second = await receiver.ReceiveMessageAsync(cancellationToken: ct);

        await AssertDifferentIdsAsync([first]);
        await Assert.That(second.MessageId).IsEqualTo(first.MessageId);
    }

    [Test]
    public async Task Only_messages_of_a_batch_without_an_id_get_one(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { PrefetchCount = 3 });

        await client.CreateSender(scope["queue"]).SendMessagesAsync(
            [new ServiceBusMessage("0"), new ServiceBusMessage("1") { MessageId = "id" }, new ServiceBusMessage("2")], ct);

        var received = await receiver.ReceiveManyAsync(3, ct);
        await AssertDifferentIdsAsync(received);
        await Assert.That(received[1].MessageId).IsEqualTo("id");
    }

    [Test]
    public async Task Scheduled_messages_get_different_ids(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        var later = DateTimeOffset.UtcNow.AddHours(10);

        await sender.ScheduleMessagesAsync([new ServiceBusMessage("0"), new ServiceBusMessage("1") { MessageId = "id" }], later, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("2") { ScheduledEnqueueTime = later }, ct);

        var peeked = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1, ct);
        await Assert.That(peeked.Count).IsEqualTo(3);
        await Assert.That(peeked.All(message => message.State == ServiceBusMessageState.Scheduled)).IsTrue();
        await AssertDifferentIdsAsync(peeked);
        await Assert.That(peeked[1].MessageId).IsEqualTo("id");
    }

    [Test]
    public async Task Every_subscription_gets_the_same_id(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Topic, ct);
        await using var client = broker.CreateClient();
        await using var first = client.CreateReceiver(scope["topic"], "first");
        await using var second = client.CreateReceiver(scope["topic"], "second");

        await client.CreateSender(scope["topic"]).SendMessagesAsync([new ServiceBusMessage("0"), new ServiceBusMessage("1")], ct);

        var inFirst = await first.ReceiveManyAsync(2, ct);
        var inSecond = await second.ReceiveManyAsync(2, ct);
        await AssertDifferentIdsAsync(inFirst);
        await Assert.That(inSecond.Select(message => $"{message.MessageId} {message.Body}"))
            .IsEquivalentTo(inFirst.Select(message => $"{message.MessageId} {message.Body}"));
    }

    [Test]
    public async Task Duplicate_detection_stores_every_message(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.DuplicateDetectionQueue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        await using var receiver = client.CreateReceiver(scope["queue"]);

        await sender.SendMessageAsync(new ServiceBusMessage("same"), ct);
        await sender.SendMessagesAsync([new ServiceBusMessage("same"), new ServiceBusMessage("same")], ct);

        await AssertDifferentIdsAsync(await receiver.ReceiveManyAsync(3, ct));
    }

    private static async Task AssertDifferentIdsAsync(IReadOnlyList<ServiceBusReceivedMessage> messages)
    {
        await Assert.That(messages.All(message => !string.IsNullOrEmpty(message.MessageId))).IsTrue();
        await Assert.That(messages.Select(message => message.MessageId).Distinct().Count()).IsEqualTo(messages.Count);
    }
}
