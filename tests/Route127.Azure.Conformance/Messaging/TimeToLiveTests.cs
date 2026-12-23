// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Message/MessageLiveTests.cs
//   (TimeToLiveSetBasedOnAbsoluteExpiryTimeAndQueueDefault, TimeToLiveSetBasedOnAbsoluteExpiryTimeAndMessageValue,
//   CanRoundTripAbsoluteExpiryCreationTime)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/test_queues.py (test_queue_message_time_to_live)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>When messages expire, and what a receiver learns about it.</summary>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class TimeToLiveTests(Route127Session broker)
{
    // Longer than the 49.7 days that fit in the header of a message.
    private static readonly TimeSpan HundredDays = TimeSpan.FromDays(100);
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(30);

    private static readonly Topology HundredDaysQueue = new()
    {
        Queues = [new("queue") { DefaultMessageTimeToLive = HundredDays }],
    };

    private static readonly Topology DeadLetteringQueue = new()
    {
        Queues = [new("queue") { DeadLetteringOnMessageExpiration = true }],
    };

    private static readonly Topology ExpiringTopic = new()
    {
        Topics =
        [
            new("topic")
            {
                DefaultMessageTimeToLive = TimeSpan.FromSeconds(2),
                Subscriptions = [new("dropping"), new("dead-lettering") { DeadLetteringOnMessageExpiration = true }],
            },
        ],
    };

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Message/MessageLiveTests.cs#L218-L240
    [Test]
    public Task TimeToLiveSetBasedOnAbsoluteExpiryTimeAndQueueDefault(CancellationToken ct) =>
        AssertHundredDaysAsync(HundredDaysQueue, new ServiceBusMessage(), ct);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Message/MessageLiveTests.cs#L242-L266
    [Test]
    public Task TimeToLiveSetBasedOnAbsoluteExpiryTimeAndMessageValue(CancellationToken ct) =>
        AssertHundredDaysAsync(Topologies.Queue, new ServiceBusMessage { TimeToLive = HundredDays }, ct);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Message/MessageLiveTests.cs#L671-L704
    [Test]
    public async Task CanRoundTripAbsoluteExpiryCreationTime(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver(scope["queue"]);
        var expiry = DateTimeOffset.UtcNow.AddDays(1);
        var creation = DateTimeOffset.UtcNow.AddMinutes(1);
        var message = new ServiceBusMessage();
        message.GetRawAmqpMessage().Properties.AbsoluteExpiryTime = expiry;
        message.GetRawAmqpMessage().Properties.CreationTime = creation;

        await client.CreateSender(scope["queue"]).SendMessageAsync(message, ct);
        var received = (await receiver.ReceiveManyAsync(1, ct))[0].GetRawAmqpMessage().Properties;

        await Assert.That(received.AbsoluteExpiryTime!.Value.ToUnixTimeSeconds()).IsEqualTo(expiry.ToUnixTimeSeconds());
        await Assert.That(received.CreationTime!.Value.ToUnixTimeSeconds()).IsEqualTo(creation.ToUnixTimeSeconds());
    }

    // The original sleeps for 15 seconds before it receives. Here the receiver is there from the start, without asking for a
    // message, so that the subqueue tells when the message has expired.
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_queues.py#L1751-L1793
    // The reason: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-dead-letter-queues
    [Test]
    public async Task Expired_message_moves_to_the_dead_letter_queue(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(DeadLetteringQueue, ct);
        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver(scope["queue"]);
        await using var deadLetters = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });

        // An empty receive opens the link, which then stays.
        await Assert.That(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(100), ct)).IsNull();
        await client.CreateSender(scope["queue"]).SendMessageAsync(
            new ServiceBusMessage("body") { TimeToLive = TimeSpan.FromSeconds(2) }, ct);
        var dead = (await deadLetters.ReceiveManyAsync(1, ct))[0];

        await Assert.That(dead.Body.ToString()).IsEqualTo("body");
        await Assert.That(dead.DeadLetterReason).IsEqualTo("TTLExpiredException");
        await Assert.That(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), ct)).IsNull();
        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
        await deadLetters.CompleteMessageAsync(dead, ct);
    }

    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-expiration says that TTL is not enforced while no client
    // listens, and that a receiver never gets an expired message.
    [Test]
    [Category("Unconfirmed")]
    public async Task Expired_message_stays_until_a_receiver_comes_and_is_not_delivered(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver(scope["queue"]);
        await client.CreateSender(scope["queue"]).SendMessageAsync(new ServiceBusMessage { TimeToLive = TimeSpan.FromSeconds(1) }, ct);

        // A peek opens no receiver of the queue. The time comes from the broker, whose clock can differ.
        var peeked = await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct);
        await Eventually.AssertAsync(
            _ => Task.FromResult(DateTimeOffset.UtcNow), now => now > peeked.ExpiresAt.AddSeconds(1), Deadline, ct);
        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNotNull();

        await Assert.That(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), ct)).IsNull();
        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-expiration: the message has no time-to-live, and the
    // topic has the smaller default.
    [Test]
    public async Task Each_subscription_handles_its_expired_copy_as_it_is_configured(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(ExpiringTopic, ct);
        await using var client = broker.CreateClient();
        await using var dropping = client.CreateReceiver(scope["topic"], "dropping");
        await using var deadLettering = client.CreateReceiver(scope["topic"], "dead-lettering");
        await using var deadLetters = client.CreateReceiver(
            scope["topic"], "dead-lettering", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        await using var dropped = client.CreateReceiver(
            scope["topic"], "dropping", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        foreach (var receiver in new[] { dropping, deadLettering })
        {
            await Assert.That(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(100), ct)).IsNull();
        }

        await client.CreateSender(scope["topic"]).SendMessageAsync(new ServiceBusMessage(), ct);

        await Assert.That((await deadLetters.ReceiveManyAsync(1, ct))[0].DeadLetterReason).IsEqualTo("TTLExpiredException");
        await Eventually.AssertAsync(
            async token => await dropping.PeekMessageAsync(fromSequenceNumber: 1, token), message => message is null, Deadline, ct);
        await Assert.That(await dropped.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    private async Task AssertHundredDaysAsync(Topology topology, ServiceBusMessage message, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(topology, ct);
        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver(scope["queue"]);

        await client.CreateSender(scope["queue"]).SendMessageAsync(message, ct);
        var received = (await receiver.ReceiveManyAsync(1, ct))[0];

        await Assert.That(received.TimeToLive).IsEqualTo(HundredDays);
        await Assert.That(received.ExpiresAt).IsEqualTo(received.GetRawAmqpMessage().Properties.CreationTime!.Value + HundredDays);
        await Assert.That(received.ExpiresAt).IsEqualTo(received.EnqueuedTime + HundredDays);
    }
}
