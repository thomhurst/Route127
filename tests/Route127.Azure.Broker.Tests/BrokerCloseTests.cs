using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <summary>What is left of a broker after its server stops.</summary>
public class BrokerCloseTests
{
    [Test]
    public async Task Close_stops_every_timer_and_gives_the_memory_back()
    {
        var fixture = new BrokerFixture(memoryBudgetInBytes: 1_000_000);
        var later = fixture.Clock.GetUtcNow().AddHours(1);
        BrokerFixture.Require(fixture.Namespace.CreateQueue(new QueueDescription("queue") { RequiresDuplicateDetection = true }));
        BrokerFixture.Require(fixture.Namespace.CreateTopic(new TopicDescription("topic") { RequiresDuplicateDetection = true }));
        fixture.CreateSubscription();
        var queue = fixture.GetEntity();
        var subscription = fixture.GetEntity("topic/Subscriptions/sub");
        BrokerFixture.Send(queue);
        BrokerFixture.Require(queue.Enqueue(TestMessages.CreateText(), new SendOptions { ScheduledEnqueueTime = later }).Error);
        fixture.SendTo(subscription);
        var (sink, _) = BrokerFixture.Receive(queue, credit: 1, ReceiveMode.PeekLock);
        BrokerFixture.Receive(subscription, credit: 1, ReceiveMode.PeekLock);
        await Assert.That(fixture.Timers.Created.Count(timer => timer.IsSet)).IsGreaterThanOrEqualTo(3);

        fixture.Broker.Close();
        fixture.Broker.Close();

        await Assert.That(fixture.Timers.Created.Count(timer => timer.IsSet)).IsEqualTo(0);
        await Assert.That(sink.ClosedReasons.Count).IsEqualTo(1);
        await Assert.That(fixture.Broker.TryGetEntity("queue", out _)).IsFalse();
        await Assert.That(fixture.Broker.TryGetEntity("topic/Subscriptions/sub", out _)).IsFalse();
    }

    [Test]
    public async Task Close_stops_the_timer_of_idle_deletion()
    {
        var idle = TimeSpan.FromMinutes(5);
        var fixture = new BrokerFixture();
        BrokerFixture.Require(fixture.Namespace.CreateQueue(new QueueDescription("queue") { AutoDeleteOnIdle = idle }));
        BrokerFixture.Require(fixture.Namespace.CreateTopic(new TopicDescription("topic") { AutoDeleteOnIdle = idle }));
        BrokerFixture.Require(fixture.Namespace.CreateSubscription(
            new SubscriptionDescription("topic", "sub") { AutoDeleteOnIdle = idle }, defaultRule: null));
        await Assert.That(fixture.Timers.Created.Count(timer => timer.IsSet)).IsEqualTo(1);

        fixture.Broker.Close();

        await Assert.That(fixture.Timers.Created.Count(timer => timer.IsSet)).IsEqualTo(0);
    }

    [Test]
    public async Task A_closed_broker_refuses_new_entities_and_messages()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue();
        var queue = fixture.GetEntity();

        fixture.Broker.Close();

        await Assert.That(fixture.Namespace.CreateQueue(new QueueDescription("new")).Error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        await Assert.That(fixture.Namespace.CreateTopic(new TopicDescription("new")).Error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        await Assert.That(BrokerFixture.Send(queue).Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
    }
}
