using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Testing;

namespace Route127.Azure.Protocol.Tests;

public class EntityLinkResolverTests
{
    private readonly EntityLinkFixture _fixture = new();

    [Test]
    [Arguments("orders")]
    [Arguments("/orders")]
    [Arguments("ORDERS")]
    [Arguments("amqps://localhost/orders")]
    [Arguments("sb://host:5672/orders")]
    [Arguments("/%6Frders")]
    public async Task Every_form_of_an_address_finds_the_queue(string address)
    {
        _fixture.OpenSender(address).Send(TestMessage.Join(Wire(TestMessage.Data)));
        _fixture.OpenReceiver(address);

        await Assert.That(_fixture.Queue.Enqueued.Count).IsEqualTo(1);
        await Assert.That(_fixture.Queue.Consumers.Count).IsEqualTo(1);
    }

    [Test]
    [Arguments("a/b/c", "a/b/c")]
    [Arguments("a/b/c", "/a/b/c")]
    [Arguments("a/b/c", "amqps://localhost/a/b/c")]
    [Arguments("a%2Fb", "/a%252Fb")]
    [Arguments("a%zz", "/a%zz")]
    public async Task A_name_can_have_slashes_and_is_decoded_once(string name, string address)
    {
        var queue = _fixture.Broker.Add(new FakeMessageEntity(name));

        _fixture.OpenReceiver(address);

        await Assert.That(queue.Consumers.Count).IsEqualTo(1);
    }

    [Test]
    [Arguments("orders/$DeadLetterQueue")]
    [Arguments("/orders/$deadletterqueue")]
    public async Task A_client_can_receive_from_the_dead_letter_subqueue(string address)
    {
        _fixture.OpenReceiver(address);

        await Assert.That(_fixture.Queue.Consumers).IsEmpty();
    }

    [Test]
    [Arguments(LinkDirection.Incoming)]
    [Arguments(LinkDirection.Outgoing)]
    public async Task A_missing_entity_is_refused_with_the_text_that_Java_and_JavaScript_look_for(LinkDirection direction)
    {
        var refusal = _fixture.GetRefusal(direction, "amqps://host/missing");

        await Assert.That(refusal?.Condition).IsEqualTo("amqp:not-found");
        await Assert.That(refusal?.Description).StartsWith("The messaging entity 'sb://localhost/missing' could not be found.");
        await Assert.That(_fixture.GetRefusal(direction, "missing", hostName: "bus.example")?.Description)
            .StartsWith("The messaging entity 'sb://bus.example/missing' could not be found.");
    }

    [Test]
    [Arguments("Disabled", true)]
    [Arguments("SendDisabled", true)]
    [Arguments("ReceiveDisabled", false)]
    [Arguments("Active", false)]
    public async Task A_sender_to_an_entity_that_does_not_accept_messages_is_refused(string status, bool isRefused)
    {
        _fixture.Broker.Namespace.CreateQueue(new QueueDescription("queue") { MaxMessageSizeInKilobytes = 256, Status = status });
        _fixture.Broker.Add(new FakeMessageEntity("queue"));
        _fixture.Broker.Namespace.CreateTopic(new TopicDescription("topic") { MaxMessageSizeInKilobytes = 256, Status = status });
        _fixture.Broker.Add(new FakeMessageEntity("topic", EntityKind.Topic));

        foreach (var address in new[] { "queue", "topic" })
        {
            var refusal = _fixture.GetRefusal(LinkDirection.Incoming, address);

            await Assert.That(refusal?.Condition).IsEqualTo(isRefused ? "com.microsoft:entity-disabled" : null);
        }
    }

    [Test]
    public async Task A_sender_to_an_entity_that_was_deleted_after_it_was_found_is_refused()
    {
        _fixture.Broker.Namespace.DeleteQueue("orders");

        await Assert.That(_fixture.GetRefusal(LinkDirection.Incoming, "orders")?.Condition).IsEqualTo("amqp:not-found");
    }

    [Test]
    [Arguments("orders/$DeadLetterQueue")]
    [Arguments("topic/Subscriptions/sub")]
    public async Task Sending_to_a_subqueue_or_subscription_is_not_allowed(string address)
    {
        _fixture.Broker.Add(new FakeMessageEntity("topic/Subscriptions/sub", EntityKind.Subscription));

        await Assert.That(_fixture.GetRefusal(LinkDirection.Incoming, address)?.Condition).IsEqualTo("amqp:not-allowed");
    }

    [Test]
    public async Task Receiving_without_a_session_from_an_entity_that_requires_one_is_not_allowed()
    {
        _fixture.Broker.Add(new FakeMessageEntity("sessions", sessions: new FakeSessionManager()));

        await Assert.That(_fixture.GetRefusal(LinkDirection.Outgoing, "sessions")?.Condition).IsEqualTo("amqp:not-allowed");
    }

    [Test]
    public async Task What_is_not_supported_yet_is_refused_as_not_implemented()
    {
        await Assert.That(_fixture.GetRefusal(LinkDirection.Outgoing, "orders", filter: "com.microsoft:session-filter")?.Condition)
            .IsEqualTo("amqp:not-implemented");
        await Assert.That(_fixture.GetRefusal(LinkDirection.Incoming, null, isCoordinator: true)?.Condition).IsEqualTo("amqp:not-implemented");
    }

    [Test]
    public async Task Another_filter_is_refused_and_not_ignored()
    {
        var refusal = _fixture.GetRefusal(LinkDirection.Outgoing, "orders", filter: "apache.org:selector-filter:string");

        await Assert.That(refusal?.Condition).IsEqualTo("amqp:not-allowed");
        await Assert.That(refusal?.Description).Contains("invalid filter type");
    }

    [Test]
    public async Task An_error_of_the_broker_refuses_a_receiver()
    {
        _fixture.Queue.Error = new BrokerError(BrokerErrorCode.EntityDisabled);

        await Assert.That(_fixture.GetRefusal(LinkDirection.Outgoing, "orders")?.Condition).IsEqualTo("com.microsoft:entity-disabled");
    }

    [Test]
    public async Task A_sender_gets_the_size_limit_of_the_entity_and_credit()
    {
        _fixture.Broker.Namespace.CreateQueue(new QueueDescription("small") { MaxMessageSizeInKilobytes = 3 });
        _fixture.Broker.Add(new FakeMessageEntity("small"));

        var standard = _fixture.OpenSender();

        await Assert.That(standard.Result.MaxMessageSize).IsEqualTo(262_144ul);
        // The type has to be a long (0x81), because .NET ignores every other one.
        await Assert.That(standard.Result.EncodedProperties.ToArray())
            .IsEquivalentTo(EntityLinkFixture.Map(("com.microsoft:max-message-batch-size", "81 00 00 00 00 00 04 00 00")));
        await Assert.That(standard.Link.GrantedCredit).IsEqualTo(1_000u);
        await Assert.That(_fixture.OpenSender("small").Result.MaxMessageSize).IsEqualTo(3_072ul);
    }

    [Test]
    public async Task A_sender_to_a_topic_gets_the_size_limit_of_the_topic()
    {
        _fixture.Broker.Namespace.CreateTopic(new TopicDescription("news") { MaxMessageSizeInKilobytes = 3 });
        var topic = _fixture.Broker.Add(new FakeMessageEntity("news", EntityKind.Topic));

        var sender = _fixture.OpenSender("news");
        sender.Send(TestMessage.Join(Wire(TestMessage.Data)));

        await Assert.That(sender.Result.MaxMessageSize).IsEqualTo(3_072ul);
        await Assert.That(sender.Result.EncodedProperties.ToArray())
            .IsEquivalentTo(EntityLinkFixture.Map(("com.microsoft:max-message-batch-size", "81 00 00 00 00 00 00 0c 00")));
        await Assert.That(topic.Enqueued.Count).IsEqualTo(1);
    }

    [Test]
    [Arguments(SenderSettleMode.Settled, ReceiveMode.ReceiveAndDelete)]
    [Arguments(SenderSettleMode.Unsettled, ReceiveMode.PeekLock)]
    [Arguments(SenderSettleMode.Mixed, ReceiveMode.PeekLock)]
    public async Task The_settle_mode_selects_the_receive_mode(SenderSettleMode settleMode, ReceiveMode expected)
    {
        _fixture.OpenReceiver(mode: settleMode);

        await Assert.That(_fixture.Queue.Consumers.Single().Options).IsEqualTo(new ConsumerOptions(expected));
    }

    private static byte[] Wire(string hex) => Route127.Amqp.Tests.Wire.Bytes(hex);
}
