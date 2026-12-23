using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-transactions#transfers-and-send-via
public class TransferListTests
{
    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    public async Task Message_goes_via_an_entity_to_its_destination(string via)
    {
        var fixture = CreateEntities();
        var target = fixture.CreateQueue("target");

        BrokerFixture.Require(AddTransfer(fixture, via, "target", "1"));
        BrokerFixture.Require(AddTransfer(fixture, via, "target", "2"));

        // Not a message of the entity on the way.
        var waiting = fixture.GetInfo(via);
        await Assert.That(waiting.TransferMessageCount).IsEqualTo(2);
        await Assert.That(waiting.ActiveMessageCount).IsEqualTo(0);
        await Assert.That(waiting.SizeInBytes).IsEqualTo(2);
        await Assert.That(ForwardingFixture.Peek(fixture.Get("queue"))).IsEmpty();
        await Assert.That(ForwardingFixture.Peek(fixture.Get("topic/Subscriptions/sub"))).IsEmpty();

        fixture.Forward();

        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(["1", "2"], CollectionOrdering.Matching);
        await Assert.That(ForwardingFixture.Peek(target)[1].EnqueuedSequenceNumber).IsEqualTo(2);
        await Assert.That(fixture.GetInfo(via).TransferMessageCount).IsEqualTo(0);
        await Assert.That(fixture.GetInfo(via).SizeInBytes).IsEqualTo(0);
    }

    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    public async Task Message_that_cannot_be_delivered_goes_to_the_subqueue_of_the_via_entity(string via)
    {
        var fixture = CreateEntities();
        fixture.CreateQueue(new QueueDescription("sessions") { RequiresSession = true });
        fixture.CreateQueue(new QueueDescription("disabled") { Status = "SendDisabled" });

        BrokerFixture.Require(AddTransfer(fixture, via, "sessions", "1"));
        BrokerFixture.Require(AddTransfer(fixture, via, "disabled", "2"));
        fixture.Forward();

        var failed = fixture.GetFailed(via);
        await Assert.That(ForwardingFixture.Peek(failed).Select(message => fixture.GetReason(message).Reason!))
            .IsEquivalentTo(["Session ID is null", "EntityDisabled"], CollectionOrdering.Matching);
        await Assert.That(fixture.GetInfo(via).TransferMessageCount).IsEqualTo(0);
        await Assert.That(fixture.GetInfo(via).TransferDeadLetterMessageCount).IsEqualTo(2);
        await Assert.That(fixture.GetInfo(via).DeadLetterMessageCount).IsEqualTo(0);

        // The subqueue of a topic has settings of its own.
        var (sink, _) = BrokerFixture.Receive(failed, credit: 1, ReceiveMode.PeekLock);
        await Assert.That(sink.Deliveries.Single().LockedUntil).IsEqualTo(fixture.Broker.Clock.GetUtcNow().AddMinutes(1));
        BrokerFixture.Require(failed.Settle(sink.Deliveries.Single().LockToken, new Settlement(SettlementKind.Complete)));

        BrokerFixture.Require(via == "topic" ? fixture.Namespace.DeleteTopic(via) : fixture.Namespace.DeleteQueue(via));
        await Assert.That(sink.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
    }

    [Test]
    public async Task A_transfer_is_a_hop()
    {
        var fixture = CreateEntities();
        fixture.CreateQueue("e");
        fixture.CreateQueue("d", "e");
        fixture.CreateQueue("c", "d");
        fixture.CreateQueue("b", "c");
        fixture.CreateQueue("a", "b");

        BrokerFixture.Require(AddTransfer(fixture, "queue", "a", "1"));
        fixture.Forward();

        await Assert.That(ForwardingFixture.PeekBodies(fixture.Get("d").DeadLetterQueue!)).IsEquivalentTo(["1"]);
    }

    [Test]
    public async Task Scheduled_transfer_keeps_its_values_when_its_time_comes()
    {
        var fixture = CreateEntities();
        fixture.CreateQueue("e");
        fixture.CreateQueue("d", "e");
        fixture.CreateQueue("c", "d");
        fixture.CreateQueue("b", "c");
        fixture.CreateQueue("a", "b");
        BrokerFixture.Require(AddTransfer(fixture, "queue", "e", "0"));
        var options = new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddHours(1) };

        BrokerFixture.Require(fixture.Get("queue").AddTransfer("a", fixture.CreateMessage("1"), options));
        fixture.Forward();
        await Assert.That(fixture.GetInfo("a").ScheduledMessageCount).IsEqualTo(1);
        fixture.Broker.Clock.Advance(TimeSpan.FromHours(1));
        fixture.Forward();

        // The transfer was the first of four hops, and the number is that of the entity on the way.
        var message = ForwardingFixture.Peek(fixture.Get("d").DeadLetterQueue!).Single();
        await Assert.That(ForwardingFixture.GetBody(message)).IsEqualTo("1");
        await Assert.That(message.EnqueuedSequenceNumber).IsEqualTo(2);
        await Assert.That(ForwardingFixture.PeekBodies(fixture.Get("e"))).IsEquivalentTo(["0"]);
    }

    [Test]
    public async Task Scheduled_transfer_to_a_topic_keeps_its_hop_count_when_its_time_comes()
    {
        var fixture = CreateEntities();
        fixture.CreateQueue("e");
        fixture.CreateQueue("d", "e");
        fixture.CreateQueue("c", "d");
        fixture.CreateQueue("b", "c");
        fixture.Subscribe("a", "sub", "b");
        var options = new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddHours(1) };

        BrokerFixture.Require(fixture.Get("queue").AddTransfer("a", fixture.CreateMessage("1"), options));
        fixture.Forward();
        await Assert.That(fixture.GetInfo("a").ScheduledMessageCount).IsEqualTo(1);
        fixture.Broker.Clock.Advance(TimeSpan.FromHours(1));
        fixture.Forward();

        // The transfer was the first of four hops. The message got its second number in the topic when it became active.
        var message = ForwardingFixture.Peek(fixture.Get("d").DeadLetterQueue!).Single();
        await Assert.That(ForwardingFixture.GetBody(message)).IsEqualTo("1");
        await Assert.That(message.EnqueuedSequenceNumber).IsEqualTo(2);
        await Assert.That(ForwardingFixture.Peek(fixture.Get("e"))).IsEmpty();
        await Assert.That(fixture.GetInfo("a").SizeInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Scheduled_message_is_scheduled_at_the_destination()
    {
        var fixture = CreateEntities();
        fixture.CreateQueue("target");
        var options = new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddHours(1) };

        BrokerFixture.Require(fixture.Get("queue").AddTransfer("target", TestMessages.CreateText(), options));
        fixture.Forward();

        await Assert.That(fixture.GetInfo("target").ScheduledMessageCount).IsEqualTo(1);
    }

    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    public async Task Deleted_entity_forgets_its_transfers_and_accepts_no_more(string via)
    {
        var fixture = CreateEntities();
        var target = fixture.CreateQueue("target");
        var entity = fixture.Broker.GetEntity(via);
        BrokerFixture.Require(AddTransfer(fixture, via, "target", "1"));

        BrokerFixture.Require(via == "topic" ? fixture.Namespace.DeleteTopic(via) : fixture.Namespace.DeleteQueue(via));
        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(target)).IsEmpty();
        await Assert.That(AddTransfer(entity, TestMessages.CreateText(), "target").Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
    }

    private static ForwardingFixture CreateEntities()
    {
        var fixture = new ForwardingFixture();
        fixture.CreateQueue("queue");
        fixture.Subscribe("topic", "sub");

        return fixture;
    }

    private static BrokerError AddTransfer(ForwardingFixture fixture, string via, string destination, string body) =>
        AddTransfer(fixture.Broker.GetEntity(via), fixture.CreateMessage(body), destination);

    private static BrokerError AddTransfer(IMessageEntity via, EncodedMessage message, string destination) => via is TopicEntity topic
        ? topic.AddTransfer(destination, message, default)
        : ((MessageEntity)via).AddTransfer(destination, message, default);
}
