using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Azure.Broker.Tests;

/// <summary>The counts for metrics, which are read without a lock.</summary>
public class MessageCountsTests
{
    [Test]
    public async Task Counts_each_message_in_the_state_that_it_has()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(4);
        fixture.Entity.Enqueue(TestMessages.CreateText(), new SendOptions { ScheduledEnqueueTime = fixture.Clock.GetUtcNow().AddHours(1) });
        var locked = fixture.Lock(max: 3);

        await Assert.That(fixture.Entity.GetMessageCounts()).IsEqualTo(new EntityMessageCounts("queue", 4, 1, 0, 0));

        fixture.Settle(locked[0], SettlementKind.Defer);
        fixture.Settle(locked[1], SettlementKind.DeadLetter);
        await Assert.That(fixture.Entity.GetMessageCounts()).IsEqualTo(new EntityMessageCounts("queue", 2, 1, 1, 1));

        // A deferred message is active while a client has it.
        var fetched = new OutgoingDelivery[1];
        fixture.Entity.ReceiveBySequenceNumber([locked[0].SequenceNumber], ReceiveMode.PeekLock, sessionId: null, fetched);
        await Assert.That(fixture.Entity.GetMessageCounts()).IsEqualTo(new EntityMessageCounts("queue", 3, 1, 0, 1));

        fixture.Settle(fetched[0], SettlementKind.Complete);
        fixture.Settle(locked[2], SettlementKind.Complete);
        fixture.Clock.Advance(TimeSpan.FromHours(1));
        await Assert.That(fixture.Entity.GetMessageCounts()).IsEqualTo(new EntityMessageCounts("queue", 2, 0, 0, 1));
    }

    [Test]
    public async Task Does_not_wait_for_the_lock_of_an_entity()
    {
        var fixture = new EntityFixture();
        fixture.Send();
        EntityMessageCounts counts;
        lock (fixture.Entity.SyncRoot)
        {
            counts = Task.Run(fixture.Entity.GetMessageCounts).WaitAsync(TestWait.Limit).GetAwaiter().GetResult();
        }

        await Assert.That(counts.Active).IsEqualTo(1);
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Reports_expired_messages_once_and_without_the_lock(bool isDeadLettered, bool hasListener)
    {
        // More than one group, so that the work continues after the first.
        const int Count = MessageExpiry.GroupSize + 10;
        var observer = new ExpiryObserver();
        var fixture = new EntityFixture(expiryObserver: observer);
        observer.Entity = fixture.Entity;
        fixture.Update(queue => queue with { DeadLetteringOnMessageExpiration = isDeadLettered });
        for (var i = 0; i < Count; i++)
        {
            fixture.Entity.Enqueue(TestMessages.CreateText(), new SendOptions { TimeToLive = TimeSpan.FromMinutes(1) });
        }

        fixture.Send();
        if (hasListener)
        {
            fixture.AddConsumer(new RecordingDeliverySink());
        }

        fixture.Clock.Advance(TimeSpan.FromMinutes(1));

        // Without a listener, nothing expires until a client receives.
        await Assert.That(observer.Count).IsEqualTo(hasListener ? Count : 0);
        fixture.AddConsumer(new RecordingDeliverySink(), credit: 1);
        await Assert.That(observer.Count).IsEqualTo(Count);
        await Assert.That(observer.IsLocked).IsFalse();
        await Assert.That(fixture.Entity.GetMessageCounts()).IsEqualTo(new EntityMessageCounts("queue", 0, 0, 0, isDeadLettered ? Count : 0));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Reports_a_deferred_message_that_expires_when_a_client_asks_for_it(bool isDeadLettered)
    {
        var observer = new ExpiryObserver();
        var fixture = new EntityFixture(expiryObserver: observer);
        observer.Entity = fixture.Entity;
        fixture.Update(queue => queue with { DeadLetteringOnMessageExpiration = isDeadLettered });
        fixture.Entity.Enqueue(TestMessages.CreateText(), new SendOptions { TimeToLive = TimeSpan.FromMinutes(1) });
        var deferred = fixture.Lock().Single();
        fixture.Settle(deferred, SettlementKind.Defer);
        fixture.Clock.Advance(TimeSpan.FromMinutes(1));
        await Assert.That(observer.Count).IsEqualTo(0);

        var result = fixture.Entity.ReceiveBySequenceNumber(
            [deferred.SequenceNumber], ReceiveMode.PeekLock, sessionId: null, new OutgoingDelivery[1]);

        await Assert.That(result.IsSuccess).IsFalse();
        await Assert.That(observer.Count).IsEqualTo(1);
        await Assert.That(observer.IsLocked).IsFalse();
    }

    [Test]
    public async Task Counts_the_scheduled_messages_that_a_topic_holds()
    {
        var fixture = new TopicFixture();
        fixture.Subscribe("sub");
        BrokerFixture.Require(fixture.Topic.Enqueue(
            TestMessages.CreateText(), new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddHours(1) }).Error);
        await Assert.That(fixture.Broker.Broker.GetMessageCounts()).IsEquivalentTo(
            [new EntityMessageCounts("topic", 0, 1, 0, 0), new EntityMessageCounts("topic/Subscriptions/sub", 0, 0, 0, 0)]);

        fixture.Broker.Clock.Advance(TimeSpan.FromHours(1));

        await Assert.That(fixture.Broker.Broker.GetMessageCounts()).IsEquivalentTo(
            [new EntityMessageCounts("topic", 0, 0, 0, 0), new EntityMessageCounts("topic/Subscriptions/sub", 1, 0, 0, 0)]);
    }

    [Test]
    public async Task Counts_messages_that_wait_to_be_forwarded_and_those_that_could_not_be()
    {
        var fixture = new ForwardingFixture();
        fixture.CreateQueue(new QueueDescription("target") { Status = "Disabled" });
        fixture.CreateQueue("source", "target");
        fixture.Send("source");
        var source = fixture.Get("source");
        await Assert.That(source.GetMessageCounts()).IsEqualTo(new EntityMessageCounts("source", 1, 0, 0, 0));

        fixture.Forward();

        await Assert.That(source.GetMessageCounts()).IsEqualTo(new EntityMessageCounts("source", 0, 0, 0, 1));
    }

    [Test]
    public async Task Counts_the_messages_that_could_not_be_sent_via_a_topic()
    {
        var fixture = new ForwardingFixture();
        fixture.Broker.CreateTopic("topic");
        var topic = (TopicEntity)fixture.Broker.GetEntity("topic");
        await Assert.That(topic.AddTransfer("missing", fixture.CreateMessage(), default)).IsEqualTo(default(BrokerError));

        fixture.Forward();

        await Assert.That(topic.GetMessageCounts()).IsEqualTo(new EntityMessageCounts("topic", 0, 0, 0, 1));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Reports_messages_that_expired_before_they_were_forwarded(bool isDeadLettered)
    {
        const int Count = MessageExpiry.GroupSize + 10;
        var observer = new ExpiryObserver { Path = "source" };
        var fixture = new ForwardingFixture(expiryObserver: observer);
        fixture.CreateQueue("target");
        observer.Entity = fixture.CreateQueue(
            new QueueDescription("source") { ForwardTo = "target", DeadLetteringOnMessageExpiration = isDeadLettered });
        for (var i = 0; i < Count; i++)
        {
            fixture.Send("source", timeToLive: TimeSpan.FromMinutes(1));
        }

        fixture.Broker.Clock.Advance(TimeSpan.FromMinutes(1));
        fixture.Forward();

        await Assert.That(observer.Count).IsEqualTo(Count);
        await Assert.That(observer.IsLocked).IsFalse();
        await Assert.That(observer.Entity.GetMessageCounts()).IsEqualTo(
            new EntityMessageCounts("source", 0, 0, 0, isDeadLettered ? Count : 0));
    }

    private sealed class ExpiryObserver : IExpiryObserver
    {
        public MessageEntity? Entity { get; set; }

        public string Path { get; init; } = "queue";

        public int Count { get; private set; }

        public bool IsLocked { get; private set; }

        public void OnExpired(string entityPath, int count)
        {
            IsLocked |= entityPath != Path || Entity!.SyncRoot.IsHeldByCurrentThread;
            Count += count;
        }
    }
}
