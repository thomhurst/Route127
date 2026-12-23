// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs (DeferMessagesList, CanPeekADeferredMessage)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/test_queues.py
//   (test_queue_by_servicebus_client_iter_messages_with_retrieve_deferred_receiver_deletemode,
//   test_queue_by_servicebus_client_iter_messages_with_retrieve_deferred_not_found, test_state_deferred)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-js at e280a953df3c08ff06a810cb9d1320421d6604ee
//   sdk/servicebus/service-bus/test/public/deferredMessage.spec.ts
//   (Abandoning a deferred message puts it back to the deferred queue, Deferring a deferred message puts it back to the
//   deferred queue, Deadlettering a deferred message moves it to dead letter queue, renewLock on a deferred message)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/messageSettler_test.go (TestDeferredMessages, TestDeferredMessage_DeadLettering)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-java at 42eb155efac0f9c8d36eedc7357862382b5fb71d
//   sdk/servicebus/azure-messaging-servicebus/src/test/java/com/azure/messaging/servicebus/ServiceBusReceiverAsyncClientIntegrationTest.java
//   (receiveDeferredMessageBySequenceNumber)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>
/// Deferring messages and receiving them by sequence number. For a received message, the .NET SDK shows the delivery count of the
/// header plus one, so the counts here are one higher than in the JavaScript tests. For a peeked message, it shows the header.
/// </summary>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class DeferralTests(Route127Session broker)
{
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L782-L834
    [Test]
    public async Task DeferMessagesList(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sent = await client.CreateSender(scope["queue"]).SendManyAsync(10, ct);
        await using var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { PrefetchCount = 10 });
        var received = await receiver.ReceiveManyAsync(10, ct);
        foreach (var message in received)
        {
            await receiver.DeferMessageAsync(message, cancellationToken: ct);
        }

        var sequenceNumbers = received.Select(message => message.SequenceNumber).ToList();
        var deferred = await receiver.ReceiveDeferredMessagesAsync(sequenceNumbers, ct);

        await MessagingExtensions.AssertSameAsync(deferred, sent);
        await Assert.That(deferred.All(message => message.State == ServiceBusMessageState.Deferred)).IsTrue();

        sequenceNumbers.Add(45);
        await AssertNotFoundAsync(receiver, sequenceNumbers, ct);
        await Assert.That(await receiver.ReceiveDeferredMessagesAsync([], ct)).IsEmpty();
    }

    // The order is that of the request, and not of the queue. No SDK test asks for another order than that of the queue.
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-amqp-request-response
    [Test]
    [Arguments(ServiceBusReceiveMode.PeekLock)]
    [Arguments(ServiceBusReceiveMode.ReceiveAndDelete)]
    [Category("Unconfirmed")]
    public async Task Messages_arrive_in_the_order_of_the_request(ServiceBusReceiveMode mode, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await DeferAsync(client, scope["queue"], 3, ct);
        await using var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { ReceiveMode = mode });

        var deferred = await receiver.ReceiveDeferredMessagesAsync([3, 1, 2], ct);

        await Assert.That(deferred.Select(message => message.SequenceNumber).SequenceEqual([3L, 1L, 2L])).IsTrue();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L943-L967
    [Test]
    public async Task CanPeekADeferredMessage(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        var received = (await receiver.ReceiveManyAsync(1, ct))[0];

        await receiver.DeferMessageAsync(received, cancellationToken: ct);

        var peeked = await receiver.PeekMessageAsync(cancellationToken: ct);
        var deferred = await receiver.ReceiveDeferredMessageAsync(peeked.SequenceNumber, ct);
        foreach (var message in (ServiceBusReceivedMessage[])[peeked, deferred])
        {
            await Assert.That((message.MessageId, message.SequenceNumber, message.State))
                .IsEqualTo((received.MessageId, received.SequenceNumber, ServiceBusMessageState.Deferred));
        }
    }

    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_queues.py#L3685-L3706
    [Test]
    public async Task StateDeferred(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        var message = (await receiver.ReceiveManyAsync(1, ct))[0];
        await Assert.That(message.State).IsEqualTo(ServiceBusMessageState.Active);

        await receiver.DeferMessageAsync(message, cancellationToken: ct);

        var deferred = await receiver.ReceiveDeferredMessageAsync(message.SequenceNumber, ct);
        await Assert.That(deferred.State).IsEqualTo(ServiceBusMessageState.Deferred);
    }

    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_queues.py#L1097-L1130
    [Test]
    public async Task RetrieveDeferredReceiverDeleteMode(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sequenceNumbers = await DeferAsync(client, scope["queue"], 10, ct);
        await using var receiver = client.CreateReceiver(
            scope["queue"], new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete });

        var deferred = await receiver.ReceiveDeferredMessagesAsync(sequenceNumbers, ct);

        await Assert.That(deferred.Count).IsEqualTo(10);
        await Assert.That(async () => await receiver.CompleteMessageAsync(deferred[0], ct)).Throws<InvalidOperationException>();
        await AssertNotFoundAsync(receiver, sequenceNumbers, ct);
        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // The original does not check that the message with a good number stays unlocked.
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_queues.py#L1139-L1171
    [Test]
    public async Task RetrieveDeferredNotFound(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await DeferAsync(client, scope["queue"], 3, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);

        await AssertNotFoundAsync(receiver, [3, 4], ct);
        await AssertNotFoundAsync(receiver, [5, 6, 7], ct);

        await Assert.That((await receiver.ReceiveDeferredMessageAsync(3, ct)).SequenceNumber).IsEqualTo(3);
    }

    // The Go test changes a property at the same time.
    // https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/test/public/deferredMessage.spec.ts#L154-L202
    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/messageSettler_test.go#L129-L178
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AbandoningOrDeferringADeferredMessagePutsItBack(bool isAbandoned, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await DeferAsync(client, scope["queue"], 1, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        var deferred = await receiver.ReceiveDeferredMessageAsync(1, ct);
        await Assert.That(deferred.DeliveryCount).IsEqualTo(2);

        var changes = new Dictionary<string, object> { ["hello"] = "world" };
        await (isAbandoned ? receiver.AbandonMessageAsync(deferred, changes, ct) : receiver.DeferMessageAsync(deferred, changes, ct));

        var peeked = await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct);
        await Assert.That((peeked.State, peeked.DeliveryCount)).IsEqualTo((ServiceBusMessageState.Deferred, 2));
        var again = await receiver.ReceiveDeferredMessageAsync(1, ct);
        await Assert.That(again.DeliveryCount).IsEqualTo(3);
        await Assert.That(again.ApplicationProperties["hello"]).IsEqualTo("world");
        await receiver.CompleteMessageAsync(again, ct);
        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/test/public/deferredMessage.spec.ts#L213-L249
    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/messageSettler_test.go#L181-L204
    [Test]
    public async Task DeadLetteringADeferredMessageMovesItToTheDeadLetterQueue(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await DeferAsync(client, scope["queue"], 1, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        await using var deadLetterReceiver = client.CreateReceiver(
            scope["queue"], new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var deferred = await receiver.ReceiveDeferredMessageAsync(1, ct);

        await receiver.DeadLetterMessageAsync(deferred, cancellationToken: ct);

        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
        var deadLettered = (await deadLetterReceiver.ReceiveManyAsync(1, ct))[0];
        await Assert.That((deadLettered.MessageId, deadLettered.DeliveryCount)).IsEqualTo((deferred.MessageId, 2));
        await deadLetterReceiver.CompleteMessageAsync(deadLettered, ct);
        await Assert.That(await deadLetterReceiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // The original waits for 2 seconds. The client here waits only until the clock of the server has moved on.
    // https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/test/public/deferredMessage.spec.ts#L259-L277
    [Test]
    public async Task RenewLockOnADeferredMessage(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await DeferAsync(client, scope["queue"], 1, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        var deferred = await receiver.ReceiveDeferredMessageAsync(1, ct);
        var firstEnd = deferred.LockedUntil;

        await Eventually.AssertAsync(
            async token =>
            {
                await receiver.RenewMessageLockAsync(deferred, token);
                return deferred.LockedUntil;
            },
            end => end > firstEnd,
            TimeSpan.FromSeconds(10),
            ct);

        await receiver.DeferMessageAsync(deferred, cancellationToken: ct);
        var again = await receiver.ReceiveDeferredMessageAsync(1, ct);
        await Assert.That(again.DeliveryCount).IsEqualTo(3);
        await receiver.CompleteMessageAsync(again, ct);
    }

    // The original settles and checks nothing after it. It runs for a queue and a subscription.
    // https://github.com/Azure/azure-sdk-for-java/blob/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/servicebus/azure-messaging-servicebus/src/test/java/com/azure/messaging/servicebus/ServiceBusReceiverAsyncClientIntegrationTest.java#L974-L1015
    [Test]
    [Arguments("complete")]
    [Arguments("abandon")]
    [Arguments("dead-letter")]
    public async Task ReceiveDeferredMessageBySequenceNumberFromASubscription(string settlement, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Topic, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["topic"]).SendManyAsync(1, ct);
        await using var receiver = client.CreateReceiver(scope["topic"], "first");
        var received = (await receiver.ReceiveManyAsync(1, ct))[0];
        await receiver.DeferMessageAsync(received, cancellationToken: ct);

        var deferred = await receiver.ReceiveDeferredMessageAsync(received.SequenceNumber, ct);

        await Assert.That(deferred.SequenceNumber).IsEqualTo(received.SequenceNumber);
        await (settlement switch
        {
            "complete" => receiver.CompleteMessageAsync(deferred, ct),
            "abandon" => receiver.AbandonMessageAsync(deferred, cancellationToken: ct),
            _ => receiver.DeadLetterMessageAsync(deferred, cancellationToken: ct),
        });
        var left = await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct);
        await Assert.That(left?.State).IsEqualTo(settlement == "abandon" ? ServiceBusMessageState.Deferred : null);
    }

    // No source says what the end of the lock does to the delivery count.
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-deferral
    [Test]
    [Category("Unconfirmed")]
    public async Task Deferred_message_whose_lock_ends_is_deferred_again_and_never_received_normally(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.MinimalLockQueue, ct);
        await using var client = broker.CreateClient();
        await DeferAsync(client, scope["queue"], 1, ct);

        // The lock does not belong to the receiver, so it also has to end after the receiver is gone.
        await using (var first = client.CreateReceiver(scope["queue"]))
        {
            await first.ReceiveDeferredMessageAsync(1, ct);
        }

        await using var receiver = client.CreateReceiver(scope["queue"]);
        await Eventually.AssertAsync(
            async token => (await receiver.PeekMessageAsync(fromSequenceNumber: 1, token)).DeliveryCount,
            count => count == 2,
            TimeSpan.FromSeconds(30),
            ct);

        // A normal receive would get the older message first.
        await client.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        var received = (await receiver.ReceiveManyAsync(1, ct))[0];
        await Assert.That(received.SequenceNumber).IsEqualTo(2);
        await receiver.CompleteMessageAsync(received, ct);
        var deferred = await receiver.ReceiveDeferredMessageAsync(1, ct);
        await receiver.CompleteMessageAsync(deferred, ct);
    }

    /// <summary>Sends messages to an empty queue, defers them, and returns their numbers, which start at 1.</summary>
    private static async Task<long[]> DeferAsync(ServiceBusClient client, string queue, int count, CancellationToken ct)
    {
        await client.CreateSender(queue).SendManyAsync(count, ct);
        await using var receiver = client.CreateReceiver(queue);
        var received = await receiver.ReceiveManyAsync(count, ct);
        foreach (var message in received)
        {
            await receiver.DeferMessageAsync(message, cancellationToken: ct);
        }

        return [.. received.Select(message => message.SequenceNumber)];
    }

    private static async Task AssertNotFoundAsync(ServiceBusReceiver receiver, IEnumerable<long> sequenceNumbers, CancellationToken ct)
    {
        var exception = await Assert.That(async () => await receiver.ReceiveDeferredMessagesAsync(sequenceNumbers, ct)).Throws<ServiceBusException>();
        await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.MessageNotFound);
    }
}
