// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs
//   (DeleteMessagesPeekLockMode, DeleteMessagesReceiveAndDeleteMode, PurgeMessagesWithOneCall, PurgeMessagesWithMultipleCalls,
//   PurgeMessagesWithDate)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/test_queues.py (test_queue_batch_delete_and_purge_wire_contract)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-js at e280a953df3c08ff06a810cb9d1320421d6604ee
//   sdk/servicebus/service-bus/test/internal/deleteMessages.spec.ts (deleteMessages above the Standard limit returns the service range,
//   deleteMessages (session), purgeMessages (session))
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>
/// Deleting messages without receiving them. The .NET tests accept any count up to the number of messages, because Azure can delete
/// fewer than match. Route127 deletes all of them, so the tests here check exact counts.
/// </summary>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class BatchDeleteTests(Route127Session broker)
{
    // The limit of one request, which a purge uses.
    private const int MaxMessages = 500;

    // Later than every message, also when the clock of the server is a little ahead.
    private static DateTimeOffset Later => DateTimeOffset.UtcNow.AddHours(1);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L1420-L1464
    [Test]
    [Arguments(ServiceBusReceiveMode.PeekLock, 10)]
    [Arguments(ServiceBusReceiveMode.ReceiveAndDelete, MaxMessages)]
    public async Task DeleteMessages(ServiceBusReceiveMode mode, int maxCount, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(10, ct);
        await using var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { ReceiveMode = mode });

        var deleted = await receiver.DeleteBatchAsync(maxCount, Later, ct);

        await Assert.That(deleted).IsEqualTo(10);
        await Assert.That(await receiver.PeekMessageAsync(cancellationToken: ct)).IsNull();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L1285-L1367
    [Test]
    [Arguments(MaxMessages)]
    [Arguments((MaxMessages * 4) + 5)]
    public async Task PurgeMessages(int count, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await SendAsync(client.CreateSender(scope["queue"]), count, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);

        var deleted = await receiver.PurgeAsync(Later, ct);

        await Assert.That(deleted).IsEqualTo(count);
        await Assert.That(await receiver.PeekMessageAsync(cancellationToken: ct)).IsNull();
    }

    // Without a time, the SDK sends that of the client, which can be behind the clock of the server.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Receiver/ServiceBusReceiver.cs#L680-L705
    [Test]
    public async Task Purge_without_a_time_deletes_what_was_sent_before(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(10, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        var deleted = 0;

        await Eventually.AssertAsync(
            async token => deleted += await receiver.PurgeAsync(null, token),
            count => count == 10,
            TimeSpan.FromSeconds(30),
            ct);

        await Assert.That(await receiver.PeekMessageAsync(cancellationToken: ct)).IsNull();
    }

    // The original waits for 15 seconds and uses the clock of the client. The time here is that of the survivor, which also shows
    // that a message of exactly this time stays.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L1369-L1418
    [Test]
    public async Task PurgeMessagesWithDate(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var sender = client.CreateSender(scope["queue"]);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        await SendAsync(sender, (MaxMessages * 3) + 2, ct);
        var sentAt = DateTimeOffset.UtcNow;
        await Eventually.AssertAsync(
            _ => Task.FromResult(DateTimeOffset.UtcNow), now => now > sentAt.AddMilliseconds(10), TimeSpan.FromSeconds(10), ct);
        await sender.SendMessageAsync(new ServiceBusMessage("Eye of the tiger") { MessageId = "survivor" }, ct);
        var survivor = await receiver.PeekMessageAsync(fromSequenceNumber: (MaxMessages * 3) + 3, ct);

        var deleted = await receiver.PurgeAsync(survivor.EnqueuedTime, ct);

        await Assert.That(deleted).IsEqualTo((MaxMessages * 3) + 2);
        var left = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1, ct);
        await Assert.That(left.Select(message => message.MessageId)).IsEquivalentTo(["survivor"]);
    }

    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_queues.py#L97-L116
    [Test]
    public async Task BatchDeleteAndPurgeWireContract(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(3, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);

        await Assert.That(await receiver.DeleteBatchAsync(1, Later, ct)).IsEqualTo(1);
        await Assert.That((await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).SequenceNumber).IsEqualTo(2);
        await Assert.That(await receiver.PurgeAsync(Later, ct)).IsEqualTo(2);
        await Assert.That(await receiver.DeleteBatchAsync(1, Later, ct)).IsEqualTo(0);
        await Assert.That(await receiver.PurgeAsync(Later, ct)).IsEqualTo(0);
        await Assert.That(await receiver.PeekMessagesAsync(1, cancellationToken: ct)).IsEmpty();
    }

    // The test shows the text only. The .NET receiver refuses the count itself, so the request goes around that check.
    // https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/test/internal/deleteMessages.spec.ts#L137-L148
    [Test]
    [Category("Unconfirmed")]
    public async Task DeleteMessagesAboveTheStandardLimitReturnsTheServiceRange(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);

        var exception = await Assert.That(async () => await receiver.DeleteBatchUncheckedAsync(MaxMessages + 1, Later, ct))
            .Throws<ArgumentOutOfRangeException>();

        await Assert.That(exception!.Message).Contains("Message count should be between 1 and 500");
        await Assert.That(await receiver.PeekMessageAsync(cancellationToken: ct)).IsNotNull();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Receiver/ServiceBusReceiver.cs#L680-L705
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Locked_deferred_scheduled_and_dead_lettered_messages_survive_a_purge(bool isSubscription, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(isSubscription ? Topologies.Topic : Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var sender = client.CreateSender(scope[isSubscription ? "topic" : "queue"]);
        await using var receiver = isSubscription ? client.CreateReceiver(scope["topic"], "first") : client.CreateReceiver(scope["queue"]);
        var deadLetterOptions = new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter };
        await using var deadLetterReceiver = isSubscription
            ? client.CreateReceiver(scope["topic"], "first", deadLetterOptions)
            : client.CreateReceiver(scope["queue"], deadLetterOptions);
        await sender.SendManyAsync(3, ct);
        var received = await receiver.ReceiveManyAsync(3, ct);
        await receiver.DeferMessageAsync(received[0], cancellationToken: ct);
        await receiver.DeadLetterMessageAsync(received[1], cancellationToken: ct);
        List<long> expected = [received[0].SequenceNumber, received[2].SequenceNumber];
        if (!isSubscription)
        {
            // On a topic it would wait there, and not in the subscription.
            expected.Add(await sender.ScheduleMessageAsync(new ServiceBusMessage(), DateTimeOffset.UtcNow.AddHours(1), ct));
        }

        await sender.SendManyAsync(2, ct);

        await Assert.That(await receiver.PurgeAsync(Later, ct)).IsEqualTo(2);

        var left = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1, ct);
        await Assert.That(left.Select(message => message.SequenceNumber).SequenceEqual(expected)).IsTrue();
        await receiver.CompleteMessageAsync(received[2], ct);
        await Assert.That(await deadLetterReceiver.PurgeAsync(Later, ct)).IsEqualTo(1);
        await Assert.That(await deadLetterReceiver.PeekMessageAsync(cancellationToken: ct)).IsNull();
    }

    // The original has one session. The other one here shows that its messages stay. The original also waits for 10 seconds.
    // https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/test/internal/deleteMessages.spec.ts#L173-L207
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DeleteMessagesOfASession(bool isSubscription, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(isSubscription ? Topologies.SessionTopic : Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        await using var sender = client.CreateSender(scope[isSubscription ? "topic" : "queue"]);
        await sender.SendMessagesAsync(CreateForSession("other", 2), ct);
        await sender.SendMessagesAsync(CreateForSession("session", 3), ct);
        await using var receiver = await AcceptAsync("session");
        await using var other = await AcceptAsync("other");
        await Assert.That((await receiver.PeekMessagesAsync(13, cancellationToken: ct)).Count).IsEqualTo(3);

        await Assert.That(await receiver.DeleteBatchAsync(2, Later, ct)).IsEqualTo(2);
        await Assert.That(await receiver.DeleteBatchAsync(3, Later, ct)).IsEqualTo(1);
        await Assert.That(await receiver.DeleteBatchAsync(3, Later, ct)).IsEqualTo(0);

        await Assert.That(await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1, ct)).IsEmpty();
        await Assert.That((await other.ReceiveManyAsync(2, ct)).All(message => message.SessionId == "other")).IsTrue();

        Task<ServiceBusSessionReceiver> AcceptAsync(string id) => isSubscription
            ? client.AcceptSessionAsync(scope["topic"], "first", id, cancellationToken: ct)
            : client.AcceptSessionAsync(scope["queue"], id, cancellationToken: ct);
    }

    // https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/test/internal/deleteMessages.spec.ts#L209-L258
    [Test]
    public async Task PurgeMessagesOfASession(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        await using var sender = client.CreateSender(scope["queue"]);
        await sender.SendMessagesAsync(CreateForSession("other", 1), ct);
        for (var i = 0; i < 3; i++)
        {
            await sender.SendMessagesAsync(CreateForSession("session", MaxMessages), ct);
        }

        await using var receiver = await client.AcceptSessionAsync(scope["queue"], "session", cancellationToken: ct);

        await Assert.That(await receiver.PurgeAsync(Later, ct)).IsEqualTo(3 * MaxMessages);

        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
        await using var other = await client.AcceptNextSessionAsync(scope["queue"], cancellationToken: ct);
        await Assert.That(other.SessionId).IsEqualTo("other");
    }

    /// <summary>Sends messages in batches that are not too large.</summary>
    private static async Task SendAsync(ServiceBusSender sender, int count, CancellationToken ct)
    {
        for (var left = count; left > 0; left -= MaxMessages)
        {
            await sender.SendManyAsync(Math.Min(left, MaxMessages), ct);
        }
    }

    private static IEnumerable<ServiceBusMessage> CreateForSession(string sessionId, int count) =>
        Enumerable.Range(0, count).Select(_ => new ServiceBusMessage { SessionId = sessionId });
}
