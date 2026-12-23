// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs
//   (CanCompleteAfterLinkReconnect, CanAbandonAfterLinkReconnect, CanDeferAfterLinkReconnect,
//   CanDeadLetterAfterLinkReconnect)
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs
//   (CannotCompleteAfterLinkReconnect, CanAbandonAfterLinkReconnect)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;
using Route127.Azure.Conformance.Messaging;

namespace Route127.Azure.Conformance.Recovery;

/// <summary>Receivers that settle a message after their connection was reset.</summary>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class ReconnectTests(Route127Session broker)
{
    private static readonly Dictionary<string, object> TestProperty = new() { ["test key"] = "test value" };

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L195-L212
    [Test]
    public Task CanCompleteAfterLinkReconnect(CancellationToken ct) => SettleAfterResetAsync(
        async (receiver, message) =>
        {
            await receiver.CompleteMessageAsync(message, ct);
            await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
        },
        ct);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L214-L233
    [Test]
    public Task CanAbandonAfterLinkReconnect(CancellationToken ct) => SettleAfterResetAsync(
        async (receiver, message) =>
        {
            await receiver.AbandonMessageAsync(message, TestProperty, ct);
            var again = await receiver.ReceiveMessageAsync(cancellationToken: ct);
            await Assert.That(again.ApplicationProperties["test key"]).IsEqualTo("test value");
            await Assert.That(again.DeliveryCount).IsEqualTo(2);
        },
        ct);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L235-L254
    [Test]
    public Task CanDeferAfterLinkReconnect(CancellationToken ct) => SettleAfterResetAsync(
        async (receiver, message) =>
        {
            await receiver.DeferMessageAsync(message, TestProperty, ct);
            var deferred = await receiver.ReceiveDeferredMessageAsync(message.SequenceNumber, ct);
            await Assert.That(deferred.ApplicationProperties["test key"]).IsEqualTo("test value");
        },
        ct);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L256-L280
    [Test]
    public Task CanDeadLetterAfterLinkReconnect(CancellationToken ct) => SettleAfterResetAsync(
        async (receiver, message) =>
        {
            await receiver.DeadLetterMessageAsync(message, TestProperty, "test reason", "test description", ct);
            await using var client = broker.CreateClient();
            await using var deadLetterReceiver = client.CreateReceiver(
                receiver.EntityPath, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
            var deadLettered = await deadLetterReceiver.ReceiveMessageAsync(cancellationToken: ct);
            await Assert.That((deadLettered.DeadLetterReason, deadLettered.DeadLetterErrorDescription)).IsEqualTo(("test reason", "test description"));
            await Assert.That(deadLettered.ApplicationProperties["test key"]).IsEqualTo("test value");
        },
        ct);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L1456-L1474
    [Test]
    public Task CannotCompleteAfterLinkReconnect(CancellationToken ct) =>
        SettleSessionAfterResetAsync((receiver, message) => receiver.CompleteMessageAsync(message, ct), ct);

    // Despite its name, the original expects a failure.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L1476-L1494
    [Test]
    public Task CannotAbandonAfterLinkReconnect(CancellationToken ct) =>
        SettleSessionAfterResetAsync((receiver, message) => receiver.AbandonMessageAsync(message, cancellationToken: ct), ct);

    private async Task SettleAfterResetAsync(Func<ServiceBusReceiver, ServiceBusReceivedMessage, Task> settle, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var proxied = broker.CreateProxiedClient();
        await proxied.Client.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        await using var receiver = proxied.Client.CreateReceiver(scope["queue"]);
        var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);

        // The original aborts the connection inside the client. Here the client has to notice the reset first. When it settles
        // on a link that is just being lost, it reports a lost message lock without asking the server:
        // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpReceiver.cs#L727-L748
        using var linkClosed = new ReceiveLinkClosed(receiver);
        proxied.Proxy.Reset();
        await linkClosed.WaitAsync(ct);

        await settle(receiver, message);

        await proxied.AssertServerHoldsNoConnectionAsync(ct);
    }

    /// <summary>
    /// The client fails without asking the server, so this also checks that another client can take the session, and gets the
    /// message that was not settled.
    /// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpReceiver.cs#L1726
    /// </summary>
    private async Task SettleSessionAfterResetAsync(Func<ServiceBusSessionReceiver, ServiceBusReceivedMessage, Task> settle, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ShortLockSessionQueue, ct);
        await using var direct = broker.CreateClient();
        await using var proxied = broker.CreateProxiedClient();
        await direct.CreateSender(scope["queue"]).SendMessageAsync(new ServiceBusMessage("body") { SessionId = "session" }, ct);
        await using var receiver = await proxied.Client.AcceptNextSessionAsync(scope["queue"], cancellationToken: ct);
        var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);

        // Before the client has recorded that the link is gone, it can try to accept the session again. The server refuses that
        // while it still holds the old connection:
        // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpReceiver.cs#L690-L693
        using var linkClosed = new ReceiveLinkClosed(receiver);
        proxied.Proxy.Reset();
        await linkClosed.WaitAsync(ct);
        var exception = await Assert.That(() => settle(receiver, message)).Throws<Exception>();

        await Assert.That(RecoveryExtensions.IsSessionLost(exception)).IsTrue().Because($"the operation threw {exception}");
        await using var other = await direct.AcceptWhenFreeAsync(scope["queue"], "session", TimeSpan.FromSeconds(20), ct);
        await Assert.That((await other.ReceiveMessageAsync(cancellationToken: ct)).MessageId).IsEqualTo(message.MessageId);
        await proxied.AssertServerHoldsNoConnectionAsync(ct);
    }
}
