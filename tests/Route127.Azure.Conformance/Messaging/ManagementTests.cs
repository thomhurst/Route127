// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs
//   (PeekSingleMessage, PeekMessagesWithACustomIdentifier, RenewMessageLock, CanRenewWithSeparateReceiver,
//   CanCompleteAfterLinkReconnect, CanAbandonAfterLinkReconnect, CanDeferAfterLinkReconnect, CanDeadLetterAfterLinkReconnect)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/test_queues.py
//   (test_queue_by_queue_client_peek_auto_increment_multiple, test_queue_by_queue_client_peek_and_receive)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-java at 42eb155efac0f9c8d36eedc7357862382b5fb71d
//   sdk/servicebus/azure-messaging-servicebus/src/test/java/com/azure/messaging/servicebus/ServiceBusReceiverClientIntegrationTest.java
//   (peekMessageEmptyEntity)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/receiver_test.go (TestReceiver_RenewMessageLock)
//   sdk/messaging/azservicebus/messageSettler_test.go (TestMessageSettlementUsingOnlyBackupSettlement)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>What the SDK does over <c>&lt;entity&gt;/$management</c>: peek, lock renewal, and settlement without the link of the message.</summary>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class ManagementTests(Route127Session broker)
{
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L161-L175
    [Test]
    public async Task PeekSingleMessage(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sent = await client.CreateSender(scope["queue"]).SendManyAsync(2, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);

        var first = await receiver.PeekMessageAsync(cancellationToken: ct);
        var second = await receiver.PeekMessageAsync(first.SequenceNumber + 1, ct);

        await MessagingExtensions.AssertSameAsync([first, second], sent);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L295-L328
    [Test]
    public async Task PeekMessagesWithACustomIdentifier(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sent = await client.CreateSender(scope["queue"]).SendManyAsync(10, ct);
        await using var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { Identifier = "MyServiceBusReceiver" });

        var peeked = new List<ServiceBusReceivedMessage>();
        while (peeked.Count < 10)
        {
            var messages = await receiver.PeekMessagesAsync(10, cancellationToken: ct);
            await Assert.That(messages).IsNotEmpty();
            peeked.AddRange(messages);
        }

        await MessagingExtensions.AssertSameAsync(peeked, sent);
    }

    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_queues.py#L3792-L3822
    [Test]
    public async Task PeekContinuesAfterTheLastMessage(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(4, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);

        var first = await receiver.PeekMessagesAsync(2, cancellationToken: ct);
        var second = await receiver.PeekMessagesAsync(2, cancellationToken: ct);

        await Assert.That(first.Select(message => message.SequenceNumber)).IsEquivalentTo([1L, 2L]);
        await Assert.That(second.Select(message => message.SequenceNumber)).IsEquivalentTo([3L, 4L]);
    }

    // The original uses a queue and a subscription. A dead-letter subqueue is an entity of its own.
    // https://github.com/Azure/azure-sdk-for-java/blob/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/servicebus/azure-messaging-servicebus/src/test/java/com/azure/messaging/servicebus/ServiceBusReceiverClientIntegrationTest.java#L413-L422
    [Test]
    [Arguments(SubQueue.None)]
    [Arguments(SubQueue.DeadLetter)]
    public async Task PeekMessageEmptyEntity(SubQueue subQueue, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { SubQueue = subQueue });

        await Assert.That(await receiver.PeekMessageAsync(cancellationToken: ct)).IsNull();
        await Assert.That(await receiver.PeekMessagesAsync(10, cancellationToken: ct)).IsEmpty();
    }

    // Also checks that a peek shows a locked message and leaves its lock and delivery count alone.
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_queues.py#L3831-L3859
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-browsing
    [Test]
    public async Task PeekAndReceive(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(4, ct);
        await using var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { PrefetchCount = 3 });

        await Assert.That((await receiver.PeekMessagesAsync(2, cancellationToken: ct)).Count).IsEqualTo(2);
        var received = await receiver.ReceiveManyAsync(3, ct);
        await Assert.That(received.All(message => message.DeliveryCount == 1)).IsTrue();
        await Assert.That((await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1, ct)).Count).IsEqualTo(4);
        foreach (var message in received)
        {
            await receiver.CompleteMessageAsync(message, ct);
        }

        var left = await receiver.PeekMessagesAsync(2, fromSequenceNumber: 1, ct);
        await Assert.That(left.Single().SequenceNumber).IsEqualTo(received[^1].SequenceNumber + 1);
    }

    // The original waits for 10 seconds. The client here waits only until the clock of the server has moved on.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L1047-L1079
    [Test]
    public async Task RenewMessageLock(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        var message = (await receiver.ReceiveManyAsync(1, ct))[0];
        var firstEnd = message.LockedUntil;

        await Eventually.AssertAsync(
            async token =>
            {
                await receiver.RenewMessageLockAsync(message, token);
                return message.LockedUntil;
            },
            end => end > firstEnd,
            TimeSpan.FromSeconds(10),
            ct);

        await receiver.CompleteMessageAsync(message, ct);
        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // Holds a message for twice the lock of the queue. A second receiver would get it if a renewal had no effect.
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-transfers-locks-settlement#renew-locks
    [Test]
    public async Task Renewed_lock_keeps_the_message_from_other_receivers(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.MinimalLockQueue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        await using var other = client.CreateReceiver(scope["queue"]);
        var message = (await receiver.ReceiveManyAsync(1, ct))[0];
        var end = message.LockedUntil + TimeSpan.FromSeconds(5);

        while (message.LockedUntil < end)
        {
            await Assert.That(await other.ReceiveMessageAsync(TimeSpan.FromSeconds(1), ct)).IsNull();
            await receiver.RenewMessageLockAsync(message, ct);
        }

        await receiver.CompleteMessageAsync(message, ct);
    }

    // The original sets the lock token to zero. Here, the lock is lost because the message was completed.
    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/receiver_test.go#L558-L614
    [Test]
    public async Task RenewOfALostLockFails(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        var message = (await receiver.ReceiveManyAsync(1, ct))[0];
        await receiver.CompleteMessageAsync(message, ct);

        var exception = await Assert.That(async () => await receiver.RenewMessageLockAsync(message, ct)).Throws<ServiceBusException>();

        await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.MessageLockLost);
        await Assert.That(exception.Message).Contains(
            "The lock supplied is invalid. Either the lock expired, or the message has already been removed from the queue");
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L178-L193
    [Test]
    public async Task CanRenewWithSeparateReceiver(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        await using var first = client.CreateReceiver(scope["queue"]);
        var message = (await first.ReceiveManyAsync(1, ct))[0];
        await first.RenewMessageLockAsync(message, ct);

        await using var second = client.CreateReceiver(scope["queue"]);
        await second.RenewMessageLockAsync(message, ct);
        await second.CompleteMessageAsync(message, ct);

        await Assert.That(await second.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // The originals break the connection inside the SDK. Here, the client that received the message is gone, or only its link.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L196-L211
    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/messageSettler_test.go#L206-L303
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task CanCompleteAfterLinkReconnect(bool closeConnection, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var firstClient = broker.CreateClient();
        var message = await ReceiveAndCloseAsync(firstClient, scope["queue"], closeConnection, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);

        await receiver.CompleteMessageAsync(message, ct);

        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L214-L231
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task CanAbandonAfterLinkReconnect(bool closeConnection, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var firstClient = broker.CreateClient();
        var message = await ReceiveAndCloseAsync(firstClient, scope["queue"], closeConnection, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);

        await receiver.AbandonMessageAsync(message, new Dictionary<string, object> { ["test key"] = "test value" }, ct);

        var again = (await receiver.ReceiveManyAsync(1, ct))[0];
        await Assert.That(again.ApplicationProperties["test key"]).IsEqualTo("test value");
        await Assert.That(again.DeliveryCount).IsEqualTo(2);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L234-L251
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task CanDeferAfterLinkReconnect(bool closeConnection, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var firstClient = broker.CreateClient();
        var message = await ReceiveAndCloseAsync(firstClient, scope["queue"], closeConnection, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);

        await receiver.DeferMessageAsync(message, new Dictionary<string, object> { ["test key"] = "test value" }, ct);

        var deferred = await receiver.ReceiveDeferredMessageAsync(message.SequenceNumber, ct);
        await Assert.That(deferred.ApplicationProperties["test key"]).IsEqualTo("test value");
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L254-L275
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task CanDeadLetterAfterLinkReconnect(bool closeConnection, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var firstClient = broker.CreateClient();
        var message = await ReceiveAndCloseAsync(firstClient, scope["queue"], closeConnection, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        await using var deadLetterReceiver = client.CreateReceiver(
            scope["queue"], new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });

        await receiver.DeadLetterMessageAsync(
            message, new Dictionary<string, object> { ["test key"] = "test value" }, "test reason", "test description", ct);

        var deadLettered = (await deadLetterReceiver.ReceiveManyAsync(1, ct))[0];
        await Assert.That(deadLettered.DeadLetterReason).IsEqualTo("test reason");
        await Assert.That(deadLettered.DeadLetterErrorDescription).IsEqualTo("test description");
        await Assert.That(deadLettered.ApplicationProperties["test key"]).IsEqualTo("test value");
    }

    /// <summary>Sends and receives one message, and then closes the client or only the receiver. The message stays locked.</summary>
    private static async Task<ServiceBusReceivedMessage> ReceiveAndCloseAsync(
        ServiceBusClient client, string queue, bool closeConnection, CancellationToken ct)
    {
        await client.CreateSender(queue).SendManyAsync(1, ct);
        var receiver = client.CreateReceiver(queue);
        var message = (await receiver.ReceiveManyAsync(1, ct))[0];
        await (closeConnection ? client.DisposeAsync() : receiver.DisposeAsync());
        return message;
    }
}
