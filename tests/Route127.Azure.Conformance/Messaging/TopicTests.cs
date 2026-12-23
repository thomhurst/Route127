// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs (SendConnectionTopic)
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs (DefaultFilter, FalseRuleFilter)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/test_subscriptions.py
//   (test_subscription_by_subscription_client_conn_str_receive_basic,
//   test_subscription_by_servicebus_client_receive_batch_with_deadletter, test_subscription_message_expiry)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class TopicTests(Route127Session broker)
{
    // Long enough for a message that was sent before another one that has arrived.
    private static readonly TimeSpan ShortWait = TimeSpan.FromSeconds(1);

    // The original only sends, over WebSockets. This uses every transport, and also checks that the message arrives.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L70-L89
    [Test]
    [MethodDataSource(typeof(TransportTests), nameof(TransportTests.Routes))]
    public async Task SendConnectionTopic(ClientRoute route, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Topic, ct);
        await using var client = broker.CreateClientFor(route);

        await client.CreateSender(scope["topic"]).SendMessageAsync(new ServiceBusMessage("body") { MessageId = "id" }, ct);

        var received = await client.CreateReceiver(scope["topic"], "first").ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That((received.MessageId, received.Body.ToString())).IsEqualTo(("id", "body"));
        await Assert.That((received.SequenceNumber, received.EnqueuedSequenceNumber)).IsEqualTo((1, 1));
    }

    // Each subscription is an independent queue:
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-queues-topics-subscriptions#topics-and-subscriptions
    [Test]
    public async Task Two_subscriptions_each_get_every_message_and_settle_it_on_their_own(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Topic, ct);
        await using var client = broker.CreateClient();
        var sent = await client.CreateSender(scope["topic"]).SendManyAsync(10, ct);
        await using var first = client.CreateReceiver(scope["topic"], "first", new ServiceBusReceiverOptions { PrefetchCount = 10 });
        await using var second = client.CreateReceiver(scope["topic"], "second", new ServiceBusReceiverOptions { PrefetchCount = 20 });

        var inFirst = await first.ReceiveManyAsync(10, ct);
        await MessagingExtensions.AssertSameAsync(inFirst, sent);
        foreach (var message in inFirst)
        {
            await first.CompleteMessageAsync(message, ct);
        }

        var inSecond = await second.ReceiveManyAsync(10, ct);
        await MessagingExtensions.AssertSameAsync(inSecond, sent);
        await Assert.That(inSecond.All(message => message.DeliveryCount == 1)).IsTrue();
        foreach (var message in inSecond)
        {
            await second.AbandonMessageAsync(message, cancellationToken: ct);
        }

        var again = await second.ReceiveManyAsync(10, ct);
        await Assert.That(again.All(message => message.DeliveryCount == 2)).IsTrue();
        await Assert.That(await first.ReceiveMessageAsync(ShortWait, ct)).IsNull();
    }

    // Each subscription locks its sessions and keeps their state on its own, because it is an independent queue:
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-sessions
    [Test]
    public async Task Subscriptions_that_require_sessions_lock_a_session_and_keep_its_state_on_their_own(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionTopic, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["topic"]).SendMessageAsync(new ServiceBusMessage("body") { SessionId = "session" }, ct);
        await using var first = await client.AcceptNextSessionAsync(scope["topic"], "first", cancellationToken: ct);
        await using var second = await client.AcceptSessionAsync(scope["topic"], "second", "session", cancellationToken: ct);

        await first.SetSessionStateAsync(BinaryData.FromString("state"), ct);
        await first.RenewSessionLockAsync(ct);
        await first.CompleteMessageAsync(await first.ReceiveMessageAsync(cancellationToken: ct), ct);

        await Assert.That(first.SessionId).IsEqualTo("session");
        await Assert.That((await first.GetSessionStateAsync(ct)).ToString()).IsEqualTo("state");
        await Assert.That(await first.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
        await Assert.That(await second.GetSessionStateAsync(ct)).IsNull();
        await Assert.That((await second.ReceiveMessageAsync(cancellationToken: ct)).Body.ToString()).IsEqualTo("body");
    }

    // Peek and lock renewal use <topic>/Subscriptions/<name>/$management. Each subscription answers for its own copies.
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-browsing
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-transfers-locks-settlement#renew-locks
    [Test]
    public async Task Subscription_messages_can_be_peeked_and_their_locks_renewed(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Topic, ct);
        await using var client = broker.CreateClient();
        var sent = await client.CreateSender(scope["topic"]).SendManyAsync(2, ct);
        await using var first = client.CreateReceiver(scope["topic"], "first");
        await using var second = client.CreateReceiver(scope["topic"], "second");
        await MessagingExtensions.AssertSameAsync(await first.PeekMessagesAsync(10, fromSequenceNumber: 1, ct), sent);

        var received = await first.ReceiveManyAsync(2, ct);
        var firstEnd = received[0].LockedUntil;
        await Eventually.AssertAsync(
            async token =>
            {
                await first.RenewMessageLockAsync(received[0], token);
                return received[0].LockedUntil;
            },
            end => end > firstEnd,
            TimeSpan.FromSeconds(10),
            ct);
        foreach (var message in received)
        {
            await first.CompleteMessageAsync(message, ct);
        }

        await Assert.That(await first.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
        await MessagingExtensions.AssertSameAsync(await second.PeekMessagesAsync(10, fromSequenceNumber: 1, ct), sent);
    }

    // Here the rules come from the configuration, and both tests send at once. RuleManagerTests has the originals.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L130-L151
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L199-L232
    [Test]
    public async Task DefaultFilter_and_FalseRuleFilter(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.TopicWithRules, ct);
        await using var client = broker.CreateClient();
        var sent = await client.CreateSender(scope["topic"]).SendManyAsync(10, ct);

        var received = await client.CreateReceiver(scope["topic"], "all", new ServiceBusReceiverOptions { PrefetchCount = 10 }).ReceiveManyAsync(10, ct);

        await MessagingExtensions.AssertSameAsync(received, sent);
        await Assert.That(await client.CreateReceiver(scope["topic"], "none").ReceiveMessageAsync(ShortWait, ct)).IsNull();
    }

    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/topic-filters
    [Test]
    public async Task Subscription_gets_only_the_messages_that_its_filter_matches(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.TopicWithRules, ct);
        await using var client = broker.CreateClient();
        await using var sender = client.CreateSender(scope["topic"]);
        foreach (var color in new[] { "blue", "red", "green", "red" })
        {
            await sender.SendMessageAsync(new ServiceBusMessage { ApplicationProperties = { ["color"] = color } }, ct);
        }

        await using var receiver = client.CreateReceiver(scope["topic"], "red");
        var received = await receiver.ReceiveManyAsync(2, ct);

        await Assert.That(received.All(message => message.ApplicationProperties["color"] is "red")).IsTrue();
        await Assert.That(await receiver.ReceiveMessageAsync(ShortWait, ct)).IsNull();
    }

    // Microsoft says that Azure keeps the first name with the last value. That its filters see the merged property is not confirmed:
    // https://github.com/Azure/azure-service-bus-emulator-installer/issues/95
    [Test]
    public async Task Subscription_gets_application_properties_merged_whose_names_differ_only_in_case(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.TopicWithRules, ct);
        await using var client = broker.CreateClient();
        var message = new ServiceBusMessage { ApplicationProperties = { ["Color"] = "blue", ["COLOR"] = "red" } };
        await client.CreateSender(scope["topic"]).SendMessageAsync(message, ct);

        foreach (var subscription in new[] { "all", "red" })
        {
            await using var receiver = client.CreateReceiver(scope["topic"], subscription);
            var received = await receiver.ReceiveMessageAsync(cancellationToken: ct);

            var merged = received.ApplicationProperties.Where(property => property.Key.Equals("color", StringComparison.OrdinalIgnoreCase));
            await Assert.That(string.Join(';', merged.Select(property => $"{property.Key}={property.Value}"))).IsEqualTo("Color=red");
        }
    }

    // Only the documentation describes the extra copies and RuleName, and nothing gives their order:
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/topic-filters#actions
    [Test]
    [Category("Unconfirmed")]
    public async Task Each_rule_with_an_action_adds_a_changed_copy(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.TopicWithRules, ct);
        await using var client = broker.CreateClient();
        var message = new ServiceBusMessage("body") { ApplicationProperties = { ["color"] = "red" } };
        await client.CreateSender(scope["topic"]).SendMessageAsync(message, ct);

        // One more than the three expected copies, so that a fourth can arrive.
        await using var receiver = client.CreateReceiver(scope["topic"], "five-rules", new ServiceBusReceiverOptions { PrefetchCount = 4 });
        var received = await receiver.ReceiveManyAsync(3, ct);

        await Assert.That(received.Select(copy => $"{Get(copy, "RuleName")},{Get(copy, "color")},{Get(copy, "size")},{copy.Body}"))
            .IsEquivalentTo([",red,,body", "a,blue,,body", "e,red,large,body"], TUnit.Assertions.Enums.CollectionOrdering.Matching);
        await Assert.That(await receiver.ReceiveMessageAsync(ShortWait, ct)).IsNull();

        static object? Get(ServiceBusReceivedMessage copy, string name) => copy.ApplicationProperties.GetValueOrDefault(name);
    }

    // The documentation names the exception, but not the values of the properties:
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-messaging-exceptions
    [Test]
    [Category("Unconfirmed")]
    public async Task Rule_that_cannot_be_evaluated_dead_letters_the_message(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.TopicWithRules, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["topic"]).SendMessageAsync(new ServiceBusMessage("body"), ct);
        await using var deadLetterReceiver = client.CreateReceiver(
            scope["topic"], "failing", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });

        var received = await deadLetterReceiver.ReceiveMessageAsync(cancellationToken: ct);

        await Assert.That(received.Body.ToString()).IsEqualTo("body");
        await Assert.That(received.DeadLetterReason).IsEqualTo("FilterException");
        await Assert.That(received.DeadLetterErrorDescription).StartsWith("Rule 'broken': ");
        await Assert.That(await client.CreateReceiver(scope["topic"], "failing").ReceiveMessageAsync(ShortWait, ct)).IsNull();
    }

    // The original also checks arguments on the side of the client.
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_subscriptions.py#L48-L85
    [Test]
    public async Task Subscription_receive_basic(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.MinimalLockTopic, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["topic"]).SendMessageAsync(new ServiceBusMessage("Sample topic message"), ct);
        await using var receiver = client.CreateReceiver(scope["topic"], "sub");

        await receiver.CompleteMessageAsync(await receiver.ReceiveMessageAsync(cancellationToken: ct), ct);

        // Longer than the lock, so that a message that was not completed would come again.
        await Assert.That(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(7), ct)).IsNull();
    }

    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_subscriptions.py#L172-L245
    [Test]
    public async Task Subscription_receive_batch_with_deadletter(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Topic, ct);
        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver(scope["topic"], "first", new ServiceBusReceiverOptions { PrefetchCount = 10 });
        await using var deadLetterReceiver = client.CreateReceiver(
            scope["topic"], "first", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter, PrefetchCount = 10 });
        var sent = await client.CreateSender(scope["topic"]).SendManyAsync(10, ct);

        foreach (var message in await receiver.ReceiveManyAsync(10, ct))
        {
            await receiver.DeadLetterMessageAsync(message, "Testing reason", "Testing description", ct);
        }

        var deadLettered = await deadLetterReceiver.ReceiveManyAsync(10, ct);
        await MessagingExtensions.AssertSameAsync(deadLettered, sent);
        await Assert.That(deadLettered.All(message => message.DeadLetterReason == "Testing reason")).IsTrue();
        await Assert.That(deadLettered.All(message => message.DeadLetterErrorDescription == "Testing description")).IsTrue();
        await Assert.That(await receiver.ReceiveMessageAsync(ShortWait, ct)).IsNull();

        // The other subscription still has the messages, without the reason.
        await using var second = client.CreateReceiver(scope["topic"], "second", new ServiceBusReceiverOptions { PrefetchCount = 10 });
        var others = await second.ReceiveManyAsync(10, ct);
        await MessagingExtensions.AssertSameAsync(others, sent);
        await Assert.That(others.All(message => message.DeadLetterReason is null)).IsTrue();
    }

    // The original sleeps until the lock has expired. Here, a second delivery shows that it has.
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_subscriptions.py#L255-L299
    [Test]
    public async Task Subscription_message_expiry(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.MinimalLockTopic, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["topic"]).SendMessageAsync(new ServiceBusMessage("Testing topic message expiry"), ct);
        await using var receiver = client.CreateReceiver(scope["topic"], "sub");
        await using var second = client.CreateReceiver(scope["topic"], "sub");
        var message = (await receiver.ReceiveManyAsync(1, ct))[0];
        var again = (await second.ReceiveManyAsync(1, ct))[0];

        var exception = await Assert.That(async () => await receiver.CompleteMessageAsync(message, ct)).Throws<ServiceBusException>();

        await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.MessageLockLost);
        exception = await Assert.That(async () => await receiver.RenewMessageLockAsync(message, ct)).Throws<ServiceBusException>();
        await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.MessageLockLost);
        await Assert.That(again.DeliveryCount).IsEqualTo(2);
        await second.CompleteMessageAsync(again, ct);
    }
}
