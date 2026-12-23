// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs (ForwardingEntity)
//   sdk/servicebus/Azure.Messaging.ServiceBus/samples/Sample21_AutoForwardIntoSession.md
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class ForwardingTests(Route127Session broker)
{
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(30);

    // Also checks the values that the message has after each step. The original creates the queues with the management API.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L857
    [Test]
    public async Task ForwardingEntity(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ForwardingQueues, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["source"]).SendMessageAsync(new ServiceBusMessage("body") { MessageId = "mid" }, ct);

        await using var receiver = client.CreateReceiver(scope["target"]);
        var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That((message.MessageId, message.Body.ToString(), message.DeliveryCount)).IsEqualTo(("mid", "body", 1));
        await Assert.That(message.DeadLetterSource).IsNull();
        await receiver.DeadLetterMessageAsync(message, "reason", "description", ct);

        await using var deadLetters = client.CreateReceiver(scope["dead-letters"]);
        message = await deadLetters.ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That((message.MessageId, message.Body.ToString(), message.DeliveryCount)).IsEqualTo(("mid", "body", 1));
        await Assert.That((message.DeadLetterReason, message.DeadLetterErrorDescription)).IsEqualTo(("reason", "description"));

        // "The name of the queue or subscription that this message was enqueued on, before it was deadlettered. Only set in
        // messages that have been dead-lettered and subsequently autoforwarded":
        // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-messages-payloads
        await Assert.That(message.DeadLetterSource).IsEqualTo(scope["target"]);
        await deadLetters.CompleteMessageAsync(message, ct);
        await Assert.That(await deadLetters.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // No source covers the time-to-live of a forwarded message: see docs/compatibility.md.
    [Test]
    public async Task Time_to_live_goes_with_a_forwarded_message(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ForwardingQueues, ct);
        await using var client = broker.CreateClient();
        var timeToLive = TimeSpan.FromMinutes(10);
        await client.CreateSender(scope["source"]).SendMessageAsync(new ServiceBusMessage("body") { TimeToLive = timeToLive }, ct);

        await using var receiver = client.CreateReceiver(scope["target"]);
        var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);

        await Assert.That(message.TimeToLive).IsEqualTo(timeToLive);
        await Assert.That(message.ExpiresAt).IsEqualTo(message.EnqueuedTime + timeToLive);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/samples/Sample21_AutoForwardIntoSession.md
    [Test]
    public async Task Subscription_forwards_into_sessions_in_order(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ForwardingToSessions, ct);
        await using var client = broker.CreateClient();
        string[] sessionIds = ["session-1", "session-2"];
        var messages =
            from i in Enumerable.Range(0, 10)
            from sessionId in sessionIds
            select new ServiceBusMessage($"message-{i}") { SessionId = sessionId };

        await client.CreateSender(scope["topic"]).SendMessagesAsync(messages, ct);

        foreach (var sessionId in sessionIds)
        {
            await using var receiver = await client.AcceptSessionAsync(scope["queue"], sessionId, cancellationToken: ct);
            for (var i = 0; i < 10; i++)
            {
                var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);
                await Assert.That((message.SessionId, message.Body.ToString())).IsEqualTo((sessionId, $"message-{i}"));
                await receiver.CompleteMessageAsync(message, ct);
            }
        }
    }

    // "A session-enabled entity only accepts messages that have a session ID", and the sample and Learn name the subscription:
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-auto-forwarding
    [Test]
    public async Task Message_without_a_session_is_dead_lettered_on_the_subscription(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ForwardingToSessions, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["topic"]).SendMessageAsync(new ServiceBusMessage("body") { MessageId = "id" }, ct);

        await using var receiver = client.CreateReceiver(
            scope["topic"], "sub", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);

        await Assert.That((message.MessageId, message.DeadLetterReason)).IsEqualTo(("id", "Session ID is null"));
    }

    // The destination can be a topic: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-auto-forwarding
    [Test]
    public async Task Topic_applies_its_rules_to_a_forwarded_message(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ForwardingToTopic, ct);
        await using var client = broker.CreateClient();
        var sent = await client.CreateSender(scope["source"]).SendManyAsync(10, ct);

        var received = await client.CreateReceiver(scope["topic"], "all", new ServiceBusReceiverOptions { PrefetchCount = 10 }).ReceiveManyAsync(10, ct);

        await MessagingExtensions.AssertSameAsync(received, sent);
        await Assert.That(await client.CreateReceiver(scope["topic"], "none").PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // The limit of four hops: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-auto-forwarding
    // Its reason and description: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-dead-letter-queues
    [Test]
    public async Task Message_is_dead_lettered_after_four_hops(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ForwardingChain, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["a"]).SendMessageAsync(new ServiceBusMessage("body") { MessageId = "id" }, ct);

        await using var receiver = client.CreateReceiver(scope["e"], new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);

        await Assert.That((message.MessageId, message.DeadLetterReason, message.DeadLetterErrorDescription)).IsEqualTo((
            "id",
            "MaxTransferHopCountExceeded",
            "The maximum number of allowed hops when forwarding between queues exceeded the limit. This value is set to 4."));
        await Assert.That(await client.CreateReceiver(scope["f"]).PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // Learn has the transfer dead-letter queue, but not the reason:
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-dead-letter-queues
    [Test]
    [Category("Unconfirmed")]
    public async Task Message_for_a_disabled_queue_is_in_the_transfer_dead_letter_queue(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ForwardingQueues, ct);
        await using var client = broker.CreateClient();
        var administration = broker.CreateAdministrationClient();
        QueueProperties target = await administration.GetQueueAsync(scope["target"], ct);
        target.Status = EntityStatus.Disabled;
        await administration.UpdateQueueAsync(target, ct);

        await client.CreateSender(scope["source"]).SendMessageAsync(new ServiceBusMessage("body") { MessageId = "id" }, ct);

        await using var receiver = client.CreateReceiver(
            scope["source"], new ServiceBusReceiverOptions { SubQueue = SubQueue.TransferDeadLetter });
        var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That((message.MessageId, message.Body.ToString(), message.DeadLetterReason)).IsEqualTo(("id", "body", "EntityDisabled"));

        QueueRuntimeProperties counts = await administration.GetQueueRuntimePropertiesAsync(scope["source"], ct);
        await Assert.That((counts.TransferDeadLetterMessageCount, counts.TransferMessageCount, counts.DeadLetterMessageCount))
            .IsEqualTo((1, 0, 0));

        await receiver.CompleteMessageAsync(message, ct);
        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // Learn says that receiving from a source fails, but not with which error:
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-auto-forwarding
    [Test]
    [Category("Unconfirmed")]
    public async Task Receiver_on_a_source_is_refused(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ForwardingQueues, ct);
        await using var client = broker.CreateClient();

        await Assert.That(async () => await client.CreateReceiver(scope["source"]).ReceiveMessageAsync(cancellationToken: ct))
            .Throws<InvalidOperationException>();
        await Assert.That(await client.CreateReceiver(scope["source"]).PeekMessageAsync(cancellationToken: ct)).IsNull();
    }

    // Not documented for messages that were there before the setting.
    [Test]
    [Category("Unconfirmed")]
    public async Task Setting_a_target_moves_the_messages_and_closes_the_receiver(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.TwoQueues, ct);
        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver(scope["source"]);
        await using var sender = client.CreateSender(scope["source"]);
        await sender.SendMessageAsync(new ServiceBusMessage("first"), ct);
        await receiver.CompleteMessageAsync(await receiver.ReceiveMessageAsync(cancellationToken: ct), ct);
        var sent = await sender.SendManyAsync(3, ct);

        var administration = broker.CreateAdministrationClient();
        QueueProperties source = await administration.GetQueueAsync(scope["source"], ct);
        source.ForwardTo = scope["target"];
        await administration.UpdateQueueAsync(source, ct);

        await using var targetReceiver = client.CreateReceiver(scope["target"], new ServiceBusReceiverOptions { PrefetchCount = 3 });
        await MessagingExtensions.AssertSameAsync(await targetReceiver.ReceiveManyAsync(3, ct), sent);
        await Assert.That(async () => await receiver.ReceiveMessageAsync(cancellationToken: ct)).Throws<InvalidOperationException>();
        await Eventually.AssertAsync(
            async token => (await administration.GetQueueRuntimePropertiesAsync(scope["source"], token)).Value.TotalMessageCount,
            count => count == 0,
            Deadline,
            ct);
    }
}
