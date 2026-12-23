// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs (Schedule, ScheduleMultipleArray)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/test_queues.py
//   (test_queue_schedule_message, test_queue_schedule_multiple_messages, test_queue_cancel_scheduled_messages, test_state_scheduled)
//   sdk/servicebus/azure-servicebus/tests/test_sessions.py (test_session_schedule_message, test_session_schedule_multiple_messages)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-js at e280a953df3c08ff06a810cb9d1320421d6604ee
//   sdk/servicebus/service-bus/test/public/sendAndSchedule.spec.ts (Schedule multiple messages, Cancel multiple Scheduled messages)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-java at 42eb155efac0f9c8d36eedc7357862382b5fb71d
//   sdk/servicebus/azure-messaging-servicebus/src/test/java/com/azure/messaging/servicebus/ServiceBusReceiverAsyncClientIntegrationTest.java
//   (sendScheduledMessageAndReceive, cancelScheduledMessage)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>Messages that become active later, from the schedule call and from a normal send.</summary>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class ScheduleTests(Route127Session broker)
{
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L199-L218
    [Test]
    public async Task Schedule(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        var time = GetTime(TimeSpan.FromHours(10));

        var number = await sender.ScheduleMessageAsync(new ServiceBusMessage("body"), time, ct);

        var message = await receiver.PeekMessageAsync(number, ct);
        await Assert.That((message.SequenceNumber, message.State, message.ScheduledEnqueueTime))
            .IsEqualTo((number, ServiceBusMessageState.Scheduled, time));
        await sender.CancelScheduledMessageAsync(number, ct);
        await Assert.That(await receiver.PeekMessageAsync(number, ct)).IsNull();
    }

    // The original peeks each message on its own.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L220-L253
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_queues.py#L3662-L3677
    [Test]
    public async Task ScheduleMultipleArray(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        var sent = CreateMessages(5);

        var numbers = await sender.ScheduleMessagesAsync(sent, GetTime(TimeSpan.FromHours(10)), ct);

        var peeked = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1, ct);
        await MessagingExtensions.AssertSameAsync(peeked, sent);
        await Assert.That(peeked.Select(message => message.SequenceNumber)).IsEquivalentTo(numbers, CollectionOrdering.Matching);
        await Assert.That(peeked.All(message => message.State == ServiceBusMessageState.Scheduled)).IsTrue();
        await sender.CancelScheduledMessagesAsync(numbers, ct);
        await Assert.That(await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1, ct)).IsEmpty();
    }

    // A normal send with the annotation. The originals peek the message and then wait for 2 minutes. Here another message, with a
    // distant time, shows the waiting state, so that a slow peek cannot fail the test. Its send also opens the link before the short time starts.
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_queues.py#L2083-L2118
    // https://github.com/Azure/azure-sdk-for-java/blob/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/servicebus/azure-messaging-servicebus/src/test/java/com/azure/messaging/servicebus/ServiceBusReceiverAsyncClientIntegrationTest.java#L402-L429
    [Test]
    public async Task SendWithAScheduledTime(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        var distantTime = GetTime(TimeSpan.FromHours(10));

        await sender.SendMessageAsync(new ServiceBusMessage("distant") { MessageId = "distant", ScheduledEnqueueTime = distantTime }, ct);
        var waiting = await receiver.PeekMessageAsync(cancellationToken: ct);
        var time = GetTime(TimeSpan.FromSeconds(3));
        await sender.SendMessageAsync(new ServiceBusMessage("body") { MessageId = "id", ScheduledEnqueueTime = time }, ct);
        var received = (await receiver.ReceiveManyAsync(1, ct))[0];

        await Assert.That((waiting.MessageId, waiting.State, waiting.ScheduledEnqueueTime))
            .IsEqualTo(("distant", ServiceBusMessageState.Scheduled, distantTime));
        await Assert.That((received.MessageId, received.Body.ToString())).IsEqualTo(("id", "body"));
        await AssertActivatedAsync(received, time);
        await receiver.CompleteMessageAsync(received, ct);
    }

    // As in the original of Python, the messages were received before, so they carry the annotations of the broker.
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_queues.py#L2127-L2213
    // https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/test/public/sendAndSchedule.spec.ts#L232-L278
    [Test]
    public async Task ScheduleMultipleMessages(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        await using var receiver = client.CreateReceiver(
            scope["queue"], new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete });
        ServiceBusMessage[] sent = [.. Enumerable.Range(0, 2).Select(index => new ServiceBusMessage($"body {index}")
        {
            MessageId = $"id {index}", Subject = "label", ContentType = "application/text", CorrelationId = "cid", To = "to", ReplyTo = "reply_to",
            ApplicationProperties = { ["key"] = "value" },
        })];
        await sender.SendMessagesAsync(sent, ct);
        var first = await receiver.ReceiveManyAsync(2, ct);
        await OpenScheduleLinkAsync(sender, ct);
        var time = GetTime(TimeSpan.FromSeconds(3));

        var numbers = await sender.ScheduleMessagesAsync(first.Select(message => new ServiceBusMessage(message)), time, ct);
        var received = await receiver.ReceiveManyAsync(2, ct);

        await Assert.That(numbers.Count).IsEqualTo(2);
        await MessagingExtensions.AssertSameAsync(received, sent);
        foreach (var message in received)
        {
            await AssertActivatedAsync(message, time);
            await Assert.That(numbers).DoesNotContain(message.SequenceNumber);
            await Assert.That((message.Subject, message.ContentType, message.CorrelationId, message.To, message.ReplyTo))
                .IsEqualTo(("label", "application/text", "cid", "to", "reply_to"));
            await Assert.That(message.ApplicationProperties["key"]).IsEqualTo("value");
        }
    }

    // The first original sends one message, and the second schedules two. The receiver has the session before the messages exist.
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_sessions.py#L1161-L1200
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_sessions.py#L1209-L1255
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ScheduleSessionMessages(bool useScheduleOperation, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        await using var receiver = await client.AcceptSessionAsync(scope["queue"], "session", cancellationToken: ct);
        var sent = CreateMessages(2);
        foreach (var message in sent)
        {
            message.SessionId = "session";
        }

        // As above, a message with a distant time opens the link before the short time starts.
        var distant = new ServiceBusMessage("distant") { SessionId = "session", ScheduledEnqueueTime = GetTime(TimeSpan.FromHours(10)) };
        if (useScheduleOperation)
        {
            await sender.ScheduleMessageAsync(distant, distant.ScheduledEnqueueTime, ct);
        }
        else
        {
            await sender.SendMessageAsync(distant, ct);
        }

        var time = GetTime(TimeSpan.FromSeconds(3));
        if (useScheduleOperation)
        {
            await sender.ScheduleMessagesAsync(sent, time, ct);
        }
        else
        {
            foreach (var message in sent)
            {
                message.ScheduledEnqueueTime = time;
            }

            await sender.SendMessagesAsync(sent, ct);
        }

        var received = await receiver.ReceiveManyAsync(2, ct);

        await MessagingExtensions.AssertSameAsync(received, sent);
        foreach (var message in received)
        {
            await Assert.That(message.SessionId).IsEqualTo("session");
            await AssertActivatedAsync(message, time);
            await receiver.CompleteMessageAsync(message, ct);
        }
    }

    // The originals wait until the time has passed. A last message with a later time shows that here.
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_queues.py#L2222-L2252
    // https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/test/public/sendAndSchedule.spec.ts#L311-L330
    // https://github.com/Azure/azure-sdk-for-java/blob/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/servicebus/azure-messaging-servicebus/src/test/java/com/azure/messaging/servicebus/ServiceBusReceiverAsyncClientIntegrationTest.java#L434-L460
    [Test]
    public async Task CancelScheduledMessages(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        await OpenScheduleLinkAsync(sender, ct);
        var time = GetTime(TimeSpan.FromSeconds(5));
        var numbers = await sender.ScheduleMessagesAsync(CreateMessages(2), time, ct);
        await sender.ScheduleMessageAsync(new ServiceBusMessage("last"), time.AddSeconds(1), ct);

        await sender.CancelScheduledMessagesAsync(numbers, ct);

        var received = await receiver.ReceiveManyAsync(1, ct);
        await Assert.That(received[0].Body.ToString()).IsEqualTo("last");
        await receiver.CompleteMessageAsync(received[0], ct);
        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // Unconfirmed: the reason. See docs/compatibility.md.
    [Test]
    public async Task Cancel_with_an_unknown_number_fails_and_cancels_nothing(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        var number = await sender.ScheduleMessageAsync(new ServiceBusMessage(), GetTime(TimeSpan.FromHours(1)), ct);

        await Assert.That(async () => await sender.CancelScheduledMessagesAsync([number, number + 1], ct))
            .Throws<ServiceBusException>().And.Member(exception => exception.Reason, reason => reason.IsEqualTo(ServiceBusFailureReason.MessageNotFound));
        await Assert.That((await receiver.PeekMessageAsync(cancellationToken: ct)).SequenceNumber).IsEqualTo(number);
    }

    // Expected results: https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-sequencing
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Scheduled_messages_on_a_topic_reach_the_matching_subscriptions_unless_cancelled(
        bool useScheduleOperation, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.FilteredTopic, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["topic"]);
        await using var red = client.CreateReceiver(scope["topic"], "red");
        await using var blue = client.CreateReceiver(scope["topic"], "blue");
        ServiceBusMessage[] sent = [CreateColored("red"), CreateColored("blue")];

        // Opens the link before the short times start, and shows that a subscription does not see a message that waits.
        var distant = CreateColored("red");
        distant.ScheduledEnqueueTime = GetTime(TimeSpan.FromHours(10));
        await sender.SendMessageAsync(distant, ct);
        await OpenScheduleLinkAsync(sender, ct);
        await Assert.That(await red.PeekMessageAsync(cancellationToken: ct)).IsNull();

        var time = GetTime(TimeSpan.FromSeconds(4));
        var cancelled = await sender.ScheduleMessagesAsync([CreateColored("red"), CreateColored("blue")], time.AddMilliseconds(-500), ct);
        if (useScheduleOperation)
        {
            await sender.ScheduleMessagesAsync(sent, time, ct);
        }
        else
        {
            foreach (var message in sent)
            {
                message.ScheduledEnqueueTime = time;
            }

            await sender.SendMessagesAsync(sent, ct);
        }

        await sender.CancelScheduledMessagesAsync(cancelled, ct);

        // The cancelled messages would come first.
        foreach (var (receiver, expected) in new[] { (red, sent[0]), (blue, sent[1]) })
        {
            var received = (await receiver.ReceiveManyAsync(1, ct))[0];
            await Assert.That(received.MessageId).IsEqualTo(expected.MessageId);
            await AssertActivatedAsync(received, time);
            await Assert.That(received.ExpiresAt).IsEqualTo(received.EnqueuedTime.AddHours(1));
            await receiver.CompleteMessageAsync(received, ct);
            await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
        }

        static ServiceBusMessage CreateColored(string color) =>
            new(color)
            {
                MessageId = Guid.NewGuid().ToString(), TimeToLive = TimeSpan.FromHours(1), ApplicationProperties = { ["color"] = color },
            };
    }

    /// <summary>Checks what the Python tests check, which holds for the first message after the scheduled time.</summary>
    private static async Task AssertActivatedAsync(ServiceBusReceivedMessage message, DateTimeOffset time)
    {
        await Assert.That(message.State).IsEqualTo(ServiceBusMessageState.Active);
        await Assert.That(message.DeliveryCount).IsEqualTo(1);
        await Assert.That(message.ScheduledEnqueueTime).IsEqualTo(time);
        await Assert.That(message.EnqueuedTime).IsGreaterThanOrEqualTo(time);
        await Assert.That(message.EnqueuedTime.ToUnixTimeSeconds()).IsEqualTo(time.ToUnixTimeSeconds());
    }

    /// <summary>Opens the link for schedule requests, so that opening it does not use up a short scheduled time.</summary>
    private static async Task OpenScheduleLinkAsync(ServiceBusSender sender, CancellationToken ct) =>
        await sender.CancelScheduledMessageAsync(
            await sender.ScheduleMessageAsync(new ServiceBusMessage(), GetTime(TimeSpan.FromHours(10)), ct), ct);

    private static ServiceBusMessage[] CreateMessages(int count) =>
        [.. Enumerable.Range(0, count).Select(index => new ServiceBusMessage($"body {index}") { MessageId = $"id {index}" })];

    /// <summary>Returns a time from now in whole milliseconds, because AMQP has no smaller unit.</summary>
    private static DateTimeOffset GetTime(TimeSpan fromNow) =>
        DateTimeOffset.FromUnixTimeMilliseconds(DateTimeOffset.UtcNow.Add(fromNow).ToUnixTimeMilliseconds());
}
