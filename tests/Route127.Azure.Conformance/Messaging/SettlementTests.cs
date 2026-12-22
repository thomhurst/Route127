// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs
//   (CompleteMessages, AbandonMessages, DeadLetterMessages, DeadLetterMessagesModifiesProperties)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/receiver_test.go (TestReceiverMessageLockExpires)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Collections.Concurrent;
using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

// The originals send batches and look at the queue with a peek. These send single messages and receive instead, until
// https://github.com/thomhurst/Route127/issues/17 and https://github.com/thomhurst/Route127/issues/18.
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class SettlementTests(Route127Session broker)
{
    // Longer than the lock of the queue, so that a message that was not completed would come again.
    private static readonly TimeSpan AfterLock = TimeSpan.FromSeconds(7);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L477-L510
    [Test]
    public async Task CompleteMessages(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.MinimalLockQueue, ct);
        await using var client = broker.CreateClient();
        var sent = await client.CreateSender(scope["queue"]).SendManyAsync(10, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);

        var received = await receiver.ReceiveManyAsync(10, ct);
        await MessagingExtensions.AssertSameAsync(received, sent);
        foreach (var message in received)
        {
            await receiver.CompleteMessageAsync(message, ct);
        }

        await Assert.That(await receiver.ReceiveMessageAsync(AfterLock, ct)).IsNull();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L586-L635
    [Test]
    public async Task AbandonMessages(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sent = await client.CreateSender(scope["queue"]).SendManyAsync(10, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);

        var received = await receiver.ReceiveManyAsync(10, ct);
        await Assert.That(received.All(message => message.DeliveryCount == 1)).IsTrue();
        foreach (var message in received)
        {
            await receiver.AbandonMessageAsync(message, new Dictionary<string, object> { ["changed"] = 5 }, ct);
        }

        // The default lock is one minute, so only the abandon can bring the messages back in the time of this test.
        var again = await receiver.ReceiveManyAsync(10, ct);
        await MessagingExtensions.AssertSameAsync(again, sent);
        await Assert.That(again.All(message => message.DeliveryCount == 2)).IsTrue();
        await Assert.That(again.All(message => message.ApplicationProperties["changed"] is 5)).IsTrue();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L637-L693
    [Test]
    public async Task DeadLetterMessages(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.MinimalLockQueue, ct);
        await using var client = broker.CreateClient();
        var sent = await client.CreateSender(scope["queue"]).SendManyAsync(10, ct);
        await using var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { PrefetchCount = 10 });
        await using var deadLetterReceiver = client.CreateReceiver(
            scope["queue"], new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });

        var received = await receiver.ReceiveManyAsync(10, ct);
        await MessagingExtensions.AssertSameAsync(received, sent);
        foreach (var message in received)
        {
            await receiver.DeadLetterMessageAsync(message, cancellationToken: ct);
        }

        var deadLettered = await deadLetterReceiver.ReceiveManyAsync(10, ct);
        await MessagingExtensions.AssertSameAsync(deadLettered, sent);
        foreach (var message in deadLettered)
        {
            await deadLetterReceiver.CompleteMessageAsync(message, ct);
        }

        var left = await Task.WhenAll(receiver.ReceiveMessageAsync(AfterLock, ct), deadLetterReceiver.ReceiveMessageAsync(AfterLock, ct));
        await Assert.That(left.All(message => message is null)).IsTrue();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L695-L779
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task DeadLetterMessagesModifiesProperties(bool setInPropertiesDict, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sent = await client.CreateSender(scope["queue"]).SendManyAsync(10, ct);
        await using var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { PrefetchCount = 10 });
        await using var deadLetterReceiver = client.CreateReceiver(
            scope["queue"], new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });

        foreach (var message in await receiver.ReceiveManyAsync(10, ct))
        {
            if (setInPropertiesDict)
            {
                var changes = new Dictionary<string, object> { ["DeadLetterReason"] = "reason", ["DeadLetterErrorDescription"] = "description" };
                await receiver.DeadLetterMessageAsync(message, changes, ct);
            }
            else
            {
                await receiver.DeadLetterMessageAsync(message, "reason", "description", ct);
            }
        }

        var deadLettered = await deadLetterReceiver.ReceiveManyAsync(10, ct);
        await MessagingExtensions.AssertSameAsync(deadLettered, sent);
        await Assert.That(deadLettered.All(message => message.DeadLetterReason == "reason")).IsTrue();
        await Assert.That(deadLettered.All(message => message.DeadLetterErrorDescription == "description")).IsTrue();
    }

    // The original sleeps until the lock has expired. Here, a second delivery shows that it has.
    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/receiver_test.go#L799-L826
    [Test]
    public async Task ReceiverMessageLockExpires(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.MinimalLockQueue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        await using var second = client.CreateReceiver(scope["queue"]);
        var message = (await receiver.ReceiveManyAsync(1, ct))[0];
        await second.ReceiveManyAsync(1, ct);

        var exception = await Assert.That(async () => await receiver.CompleteMessageAsync(message, ct)).Throws<ServiceBusException>();

        await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.MessageLockLost);
    }

    // Moving a message locks it in neither queue, whatever the order in which the two queues are used.
    [Test]
    public async Task Dead_lettering_from_several_receivers_loses_no_message_and_no_lock(CancellationToken ct)
    {
        const int Count = 200;
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sent = await client.CreateSender(scope["queue"]).SendManyAsync(Count, ct);
        var completed = new ConcurrentBag<string>();
        using var done = CancellationTokenSource.CreateLinkedTokenSource(ct);

        var moves = Enumerable.Range(0, 4).Select(_ => DeadLetterAsync());
        var completions = Enumerable.Range(0, 4).Select(_ => CompleteAsync());
        await Task.WhenAll([.. moves, .. completions]);

        await Assert.That(completed).IsEquivalentTo(sent.Select(message => message.MessageId));

        async Task DeadLetterAsync()
        {
            await using var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { PrefetchCount = 10 });
            try
            {
                await foreach (var message in receiver.ReceiveMessagesAsync(done.Token))
                {
                    await receiver.DeadLetterMessageAsync(message, "reason", cancellationToken: ct);
                }
            }
            catch (TaskCanceledException) when (!ct.IsCancellationRequested)
            {
                // All messages were completed.
            }
        }

        async Task CompleteAsync()
        {
            await using var receiver = client.CreateReceiver(
            scope["queue"], new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
            try
            {
                await foreach (var message in receiver.ReceiveMessagesAsync(done.Token))
                {
                    await receiver.CompleteMessageAsync(message, ct);
                    completed.Add(message.MessageId);
                    if (completed.Count == Count)
                    {
                        await done.CancelAsync();
                    }
                }
            }
            catch (TaskCanceledException) when (!ct.IsCancellationRequested)
            {
                // All messages were completed.
            }
        }
    }
}
