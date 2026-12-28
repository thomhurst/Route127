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
    [Arguments(BrokerErrorCode.EntityDisabled, "com.microsoft:entity-disabled")]
    [Arguments(BrokerErrorCode.EntityNotFound, "amqp:not-found")]
    [Arguments(BrokerErrorCode.NotAllowed, "amqp:not-allowed")]
    public async Task A_sender_is_refused_with_the_reason_of_the_entity(BrokerErrorCode code, string condition)
    {
        _fixture.Queue.Error = new BrokerError(code);

        await Assert.That(_fixture.GetRefusal(LinkDirection.Incoming, "orders")?.Condition).IsEqualTo(condition);
    }

    [Test]
    public async Task Receiving_without_a_session_from_an_entity_that_requires_one_is_not_allowed()
    {
        _fixture.Broker.Add(new FakeMessageEntity("sessions", sessions: new FakeSessionManager()));

        await Assert.That(_fixture.GetRefusal(LinkDirection.Outgoing, "sessions")?.Condition).IsEqualTo("amqp:not-allowed");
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
        _fixture.Broker.Add(new FakeMessageEntity("small") { SendLimit = 3_072 });

        var standard = _fixture.OpenSender();

        await Assert.That(standard.Result.MaxMessageSize).IsEqualTo(262_144ul);
        // The type has to be a long (0x81), because .NET ignores every other one.
        await Assert.That(standard.Result.EncodedProperties.ToArray())
            .IsEquivalentTo(EntityLinkFixture.Map(("com.microsoft:max-message-batch-size", "81 00 00 00 00 00 04 00 00")));
        await Assert.That(standard.Link.GrantedCredit).IsEqualTo(1_000u);
        await Assert.That(_fixture.OpenSender("small").Result.MaxMessageSize).IsEqualTo(3_072ul);
    }

    // "the maximum batch size is 1 MB", also for an entity that accepts larger messages:
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-premium-messaging#large-messages-support
    [Test]
    public async Task A_batch_has_at_most_1_MB_when_messages_can_be_larger()
    {
        _fixture.Broker.Add(new FakeMessageEntity("large") { SendLimit = 104_857_600 });

        var result = _fixture.OpenSender("large").Result;

        await Assert.That(result.MaxMessageSize).IsEqualTo(104_857_600ul);
        await Assert.That(result.EncodedProperties.ToArray())
            .IsEquivalentTo(EntityLinkFixture.Map(("com.microsoft:max-message-batch-size", "81 00 00 00 00 00 10 00 00")));
    }

    [Test]
    public async Task A_sender_to_a_topic_gets_the_size_limit_of_the_topic()
    {
        var topic = _fixture.Broker.Add(new FakeMessageEntity("news", EntityKind.Topic) { SendLimit = 3_072 });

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
