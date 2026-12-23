// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs
//   (ReceiverDrainsOnClosing, ReceiveMessagesWhenQueueEmpty, CancelingDoesNotLoseMessages, ReceiveMessagesInPeekLockMode,
//   ReceiveMessagesInReceiveAndDeleteMode, MaxWaitTimeRespected, CanHaveManyUnsettledMessages)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Diagnostics;
using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class ReceiverTests(Route127Session broker)
{
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L440-L475
    [Test]
    public async Task ReceiveMessagesInPeekLockMode(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sent = await client.CreateSender(scope["queue"]).SendManyAsync(10, ct);
        await using var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { PrefetchCount = 10 });

        var received = await receiver.ReceiveManyAsync(10, ct);

        await MessagingExtensions.AssertSameAsync(received, sent);
        await Assert.That(received.All(message => message.DeliveryCount == 1)).IsTrue();

        // Nothing was completed, so all messages are still there.
        await MessagingExtensions.AssertSameAsync(await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1, ct), sent);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L969-L1004
    [Test]
    public async Task ReceiveMessagesInReceiveAndDeleteMode(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sent = await client.CreateSender(scope["queue"]).SendManyAsync(10, ct);
        await using var receiver = client.CreateReceiver(
            scope["queue"], new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete });

        await MessagingExtensions.AssertSameAsync(await receiver.ReceiveManyAsync(10, ct), sent);

        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L330-L365
    // The original has a try timeout of 120 seconds, and measures that the cancellation ends the call. Here the test hangs without it.
    [Test]
    [Timeout(HangingTest.Limit)]
    public async Task ReceiveMessagesWhenQueueEmpty(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient(HangingTest.CreatePatientOptions());
        await client.CreateSender(scope["queue"]).SendManyAsync(2, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        foreach (var message in await receiver.ReceiveManyAsync(2, ct))
        {
            await receiver.CompleteMessageAsync(message, ct);
        }

        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cancellation.CancelAfter(TimeSpan.FromSeconds(3));

        await Assert.That(async () => await receiver.ReceiveMessagesAsync(1, cancellationToken: cancellation.Token)).Throws<TaskCanceledException>();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L1081-L1114
    // The original uses one client, and measures that the first call ends before its try timeout. Here the test hangs otherwise.
    [Test]
    [Timeout(HangingTest.Limit)]
    public async Task MaxWaitTimeRespected(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var patient = broker.CreateClient(HangingTest.CreatePatientOptions());
        await using var patientReceiver = patient.CreateReceiver(scope["queue"]);

        await Assert.That(await patientReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct)).IsNull();

        // Without a wait time, the client waits for its try timeout. A pause of the machine only makes that longer.
        await using var client = broker.CreateClient(new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions { TryTimeout = TimeSpan.FromSeconds(20), MaxRetries = 0 },
        });
        await using var receiver = client.CreateReceiver(scope["queue"]);
        var watch = Stopwatch.StartNew();
        await Assert.That(await receiver.ReceiveMessageAsync(cancellationToken: ct)).IsNull();
        await Assert.That(watch.Elapsed).IsGreaterThan(TimeSpan.FromSeconds(10));
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L1236-L1261
    [Test]
    public async Task CanHaveManyUnsettledMessages(CancellationToken ct)
    {
        const int SentCount = 6000;
        const int MessagesPerBatch = 1000;
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var sender = client.CreateSender(scope["queue"]);
        for (var i = 0; i < SentCount / MessagesPerBatch; i++)
        {
            await sender.SendManyAsync(MessagesPerBatch, ct);
        }

        await using var receiver = client.CreateReceiver(scope["queue"]);

        var received = await receiver.ReceiveManyAsync(SentCount, ct);

        await Assert.That(received.Select(message => message.MessageId).Distinct().Count()).IsEqualTo(SentCount);
    }

    // A client drains its link when it closes. A message that arrives during that must not wait for its lock to expire.
    // The original sends all the time, so a message can also arrive just before the close. The client can lose that one: it has
    // no credit left to drain, and closes the link before it has released the message, which fails then. The message stays locked,
    // and its next delivery is the second. So this test sends only after the close has begun. CloseAsync has asked for the drain
    // when it returns its task, because the link is open. The sender has its own connection, so the message can overtake the drain.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpReceiver.cs#L1679-L1702
    // https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/ReceivingAmqpLink.cs#L567-L635
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L77-L122
    [Test]
    [Timeout(HangingTest.Limit)]
    public async Task ReceiverDrainsOnClosing(CancellationToken ct)
    {
        await using var client = broker.CreateClient(HangingTest.CreatePatientOptions());
        await using var sendingClient = broker.CreateClient();

        await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => CloseManyAsync()));

        async Task CloseManyAsync()
        {
            await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
            await using var sender = sendingClient.CreateSender(scope["queue"]);
            for (var i = 0; i < 100; i++)
            {
                // The queue is empty, so this leaves an open link with a credit that the server can use.
                await using var closing = client.CreateReceiver(scope["queue"]);
                await Assert.That(await closing.ReceiveMessageAsync(TimeSpan.FromMilliseconds(10), ct)).IsNull();

                var close = closing.CloseAsync(ct);
                await sender.SendMessageAsync(new ServiceBusMessage(), ct);
                await close;

                await using var receiver = client.CreateReceiver(scope["queue"]);
                var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);
                await Assert.That(message).IsNotNull();
                await Assert.That(message!.DeliveryCount).IsEqualTo(1);
                await receiver.CompleteMessageAsync(message, ct);
            }
        }
    }

    // The original cancels after 500 ms, whatever the client does then. That can lose a message in the client: when a message
    // arrives, the client completes the receive call on another thread, and a cancellation can complete the call before that.
    // With receive-and-delete, the server no longer has the message. So this test cancels only when no message is on its way.
    // https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/ReceivingAmqpLink.cs#L566-L635
    // https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/ReceivingAmqpLink.cs#L758-L766
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L367-L411
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task CancelingDoesNotLoseMessages(bool prefetch, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var sender = client.CreateSender(scope["queue"]);
        var sent = await sender.SendManyAsync(10, ct);
        await using var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete, PrefetchCount = prefetch ? 10 : 0,
        });

        // As in the original: a call with a cancelled token, while the other messages wait in the client or on the server.
        var received = new List<ServiceBusReceivedMessage>(await receiver.ReceiveManyAsync(5, ct));
        await Assert.That(async () => await receiver.ReceiveMessageAsync(cancellationToken: new CancellationToken(canceled: true)))
            .Throws<TaskCanceledException>();
        received.AddRange(await receiver.ReceiveManyAsync(5, ct));
        await MessagingExtensions.AssertSameAsync(received, sent);

        // A call that waits. The queue is empty, so no message can arrive while it is cancelled. The link is open, so the call
        // waits on it when it returns its task, and without prefetch it has asked the server for a message. The server can then
        // send the next message while no call waits, and the client keeps it for the next call.
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var waiting = receiver.ReceiveMessageAsync(cancellationToken: cancellation.Token);
        await cancellation.CancelAsync();
        await Assert.That(async () => await waiting).Throws<TaskCanceledException>();

        var sentLater = await sender.SendManyAsync(10, ct);
        await MessagingExtensions.AssertSameAsync(await receiver.ReceiveManyAsync(10, ct), sentLater);
    }
}
