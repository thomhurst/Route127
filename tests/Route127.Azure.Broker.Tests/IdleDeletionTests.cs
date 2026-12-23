using System.Diagnostics;
using Microsoft.Extensions.Time.Testing;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Azure.Broker.Tests;

/// <summary>Entities with <c>AutoDeleteOnIdle</c>, which disappear when nobody uses them.</summary>
/// <remarks>
/// The activities are those of
/// https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-expiration#idleness
/// </remarks>
public class IdleDeletionTests
{
    private const string SubscriptionPath = "topic/Subscriptions/sub";
    private const string DeadLetterPath = "queue/$DeadLetterQueue";
    private const string TransferDeadLetterSuffix = "/$Transfer/$DeadLetterQueue";

    private static readonly TimeSpan Idle = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Part = TimeSpan.FromMinutes(3);
    private static readonly TimeSpan Moment = TimeSpan.FromMilliseconds(1);

    private static readonly Dictionary<string, Action<BrokerFixture>> Activities = new()
    {
        ["queue: send"] = f => BrokerFixture.Require(BrokerFixture.Send(f.GetEntity())),
        ["queue: send a batch"] = f => BrokerFixture.Require(
            f.GetEntity().EnqueueBatch([new EnqueueItem(TestMessages.CreateText(), default)], new long[1])),
        ["queue: receive nothing"] = f => ReceiveNothing(f.GetEntity()),
        ["queue: receive by number"] = f => f.GetEntity().ReceiveBySequenceNumber(
            [1], ReceiveMode.PeekLock, sessionId: null, new OutgoingDelivery[1]),
        ["queue: delete messages in a batch"] = f => DeleteNothing(f.GetEntity()),
        ["queue: peek"] = f => BrokerFixture.Peek(f.GetEntity()),
        ["queue: schedule"] = f => BrokerFixture.Require(f.GetEntity().Enqueue(
            TestMessages.CreateText(), new SendOptions { ScheduledEnqueueTime = f.Clock.GetUtcNow().AddDays(1) }).Error),
        ["queue: update"] = f => BrokerFixture.Require(f.Namespace.UpdateQueue(new QueueDescription("queue") { MaxDeliveryCount = 3 })),
        ["queue: peek at the dead-letter subqueue"] = f => BrokerFixture.Peek(f.GetEntity(DeadLetterPath)),
        ["queue: receive from the dead-letter subqueue"] = f => ReceiveNothing(f.GetEntity(DeadLetterPath)),
        ["queue: peek at the transfer dead-letter subqueue"] = f => BrokerFixture.Peek(f.GetEntity("queue" + TransferDeadLetterSuffix)),
        ["queue: receive from the transfer dead-letter subqueue"] = f => ReceiveNothing(f.GetEntity("queue" + TransferDeadLetterSuffix)),
        ["topic: send"] = f => BrokerFixture.Require(BrokerFixture.Send(f.GetEntity("topic"))),
        ["topic: schedule"] = f => BrokerFixture.Require(f.GetEntity("topic").Enqueue(
            TestMessages.CreateText(), new SendOptions { ScheduledEnqueueTime = f.Clock.GetUtcNow().AddDays(1) }).Error),
        ["topic: update"] = f => BrokerFixture.Require(f.Namespace.UpdateTopic(new TopicDescription("topic") { UserMetadata = "new" })),
        ["topic: create a subscription"] = f => f.CreateSubscription(name: "other"),
        ["topic: peek at the transfer dead-letter subqueue"] = f => BrokerFixture.Peek(f.GetEntity("topic" + TransferDeadLetterSuffix)),
        ["topic: receive from the transfer dead-letter subqueue"] = f => ReceiveNothing(f.GetEntity("topic" + TransferDeadLetterSuffix)),
        ["subscription: receive nothing"] = f => ReceiveNothing(f.GetEntity(SubscriptionPath)),
        ["subscription: delete messages in a batch"] = f => DeleteNothing(f.GetEntity(SubscriptionPath)),
        ["subscription: peek"] = f => BrokerFixture.Peek(f.GetEntity(SubscriptionPath)),
        ["subscription: peek at the transfer dead-letter subqueue"] = f => BrokerFixture.Peek(f.GetEntity(SubscriptionPath + TransferDeadLetterSuffix)),
        ["subscription: receive from the transfer dead-letter subqueue"] = f => ReceiveNothing(f.GetEntity(SubscriptionPath + TransferDeadLetterSuffix)),
        ["subscription: update"] = f => BrokerFixture.Require(
            f.Namespace.UpdateSubscription(new SubscriptionDescription("topic", "sub") { MaxDeliveryCount = 3 })),
        ["subscription: add a rule"] = f => BrokerFixture.Require(
            f.Namespace.CreateRule("topic", "sub", new RuleDescription("rule", new FalseFilter()))),
        ["subscription: update a rule"] = f => BrokerFixture.Require(
            f.Namespace.UpdateRule("topic", "sub", new RuleDescription("$Default", new FalseFilter()))),
        ["subscription: remove a rule"] = f => BrokerFixture.Require(f.Namespace.DeleteRule("topic", "sub", "$Default")),
    };

    public static IEnumerable<string> GetActivities() => Activities.Keys;

    public static IEnumerable<string> GetSubscriptionActivities() =>
        Activities.Keys.Where(name => name.StartsWith("subscription", StringComparison.Ordinal));

    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    [Arguments(SubscriptionPath)]
    public async Task Idle_entity_is_deleted_at_its_deadline(string path)
    {
        var fixture = CreateEntities(path);

        fixture.Clock.Advance(Idle - Moment);
        await Assert.That(Exists(fixture, path)).IsTrue();

        fixture.Clock.Advance(Moment);
        await Assert.That(Exists(fixture, path)).IsFalse();
        await Assert.That(fixture.Namespace.GetRuntimeInfo(path)).IsNull();
        await Assert.That(fixture.Timers.Created.Any(timer => timer.IsSet)).IsFalse();
    }

    [Test]
    [MethodDataSource(nameof(GetActivities))]
    public async Task Activity_postpones_the_deletion(string activity)
    {
        var path = activity[..activity.IndexOf(':', StringComparison.Ordinal)] switch
        {
            "subscription" => SubscriptionPath,
            var name => name,
        };
        var fixture = CreateEntities(path);

        fixture.Clock.Advance(Part);
        Activities[activity](fixture);
        fixture.Clock.Advance(Idle - Moment);
        await Assert.That(Exists(fixture, path)).IsTrue();

        fixture.Clock.Advance(Moment);
        await Assert.That(Exists(fixture, path)).IsFalse();
    }

    [Test]
    [MethodDataSource(nameof(GetSubscriptionActivities))]
    public async Task Activity_on_a_subscription_keeps_its_topic(string activity)
    {
        var fixture = CreateEntities("topic");

        fixture.Clock.Advance(Part);
        Activities[activity](fixture);
        fixture.Clock.Advance(Idle - Moment);
        await Assert.That(Exists(fixture, "topic")).IsTrue();

        fixture.Clock.Advance(Moment);
        await Assert.That(Exists(fixture, "topic")).IsFalse();
    }

    [Test]
    public async Task Other_operations_do_not_postpone_the_deletion()
    {
        var fixture = CreateEntities("queue");
        BrokerFixture.Require(fixture.Namespace.UpdateQueue(new QueueDescription("queue") { LockDuration = TimeSpan.FromMinutes(4) }));
        var entity = fixture.GetEntity();
        BrokerFixture.Send(entity);
        var (sink, _) = BrokerFixture.Receive(entity, credit: 1, ReceiveMode.PeekLock);
        var token = sink.Deliveries.Single().LockToken;

        fixture.Clock.Advance(Part);
        _ = fixture.Namespace.GetQueue("queue");
        _ = fixture.Namespace.ListQueues(0, 100);
        _ = fixture.Namespace.GetRuntimeInfo("queue");
        _ = entity.GetSendLimit();
        BrokerFixture.Require(entity.RenewLock(token));
        BrokerFixture.Require(entity.Settle(token, new Settlement(SettlementKind.Complete)));
        fixture.Clock.Advance(Idle - Part);

        await Assert.That(Exists(fixture, "queue")).IsFalse();
    }

    [Test]
    public async Task Locked_message_does_not_keep_the_entity()
    {
        var fixture = CreateEntities("queue");
        BrokerFixture.Require(fixture.Namespace.UpdateQueue(new QueueDescription("queue") { LockDuration = TimeSpan.FromMinutes(4) }));
        var entity = fixture.GetEntity();
        BrokerFixture.Send(entity);
        var (sink, _) = BrokerFixture.Receive(entity, credit: 1, ReceiveMode.PeekLock);
        var token = sink.Deliveries.Single().LockToken;

        // The lock is valid until after the deletion, because renewing it is not among the documented activities.
        fixture.Clock.Advance(Part);
        BrokerFixture.Require(entity.RenewLock(token));
        fixture.Clock.Advance(Idle - Part);

        await Assert.That(Exists(fixture, "queue")).IsFalse();
        await Assert.That(entity.Settle(token, new Settlement(SettlementKind.Complete)).Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
    }

    [Test]
    public async Task Refused_receive_does_not_postpone_the_deletion()
    {
        var fixture = new BrokerFixture();
        BrokerFixture.Require(fixture.Namespace.CreateQueue(
            new QueueDescription("queue") { AutoDeleteOnIdle = Idle, RequiresSession = true, LockDuration = TimeSpan.FromMinutes(4) }));
        var entity = fixture.GetEntity();
        BrokerFixture.Require((await entity.Sessions!.AcceptAsync("a", TimeSpan.Zero, default)).Error);

        fixture.Clock.Advance(Part);
        var accepted = await entity.Sessions.AcceptAsync("a", TimeSpan.Zero, default);
        var received = entity.ReceiveBySequenceNumber([1], ReceiveMode.PeekLock, "unknown", new OutgoingDelivery[1]);
        await Assert.That(accepted.Error.Code).IsEqualTo(BrokerErrorCode.SessionCannotBeLocked);
        await Assert.That(received.Error.Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        fixture.Clock.Advance(Idle - Part);

        await Assert.That(Exists(fixture, "queue")).IsFalse();
    }

    [Test]
    [Arguments(null)]
    [Arguments("a")]
    public async Task Accepting_a_session_postpones_the_deletion(string? sessionId)
    {
        var fixture = new BrokerFixture();
        BrokerFixture.Require(fixture.Namespace.CreateQueue(
            new QueueDescription("queue") { AutoDeleteOnIdle = Idle, RequiresSession = true }));

        // Without an id there is no session to accept, which is a receive that finds nothing.
        fixture.Clock.Advance(Part);
        var accepted = await fixture.GetEntity().Sessions!.AcceptAsync(sessionId, TimeSpan.Zero, default);
        await Assert.That(accepted.Error.Code).IsEqualTo(sessionId is null ? BrokerErrorCode.Timeout : default);
        fixture.Clock.Advance(Idle - Moment);
        await Assert.That(Exists(fixture, "queue")).IsTrue();

        fixture.Clock.Advance(Moment);
        await Assert.That(Exists(fixture, "queue")).IsFalse();
    }

    [Test]
    public async Task Message_that_a_topic_adds_does_not_keep_the_subscription()
    {
        var fixture = CreateEntities(SubscriptionPath);

        fixture.Clock.Advance(Part);
        BrokerFixture.Require(BrokerFixture.Send(fixture.GetEntity("topic")));
        fixture.Clock.Advance(Idle - Part);

        await Assert.That(Exists(fixture, SubscriptionPath)).IsFalse();
        await Assert.That(Exists(fixture, "topic")).IsTrue();
        await Assert.That(fixture.Namespace.GetRuntimeInfo("topic")!.Value.SubscriptionCount).IsEqualTo(0);
        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    [Arguments("queue", "queue")]
    [Arguments("queue", DeadLetterPath)]
    [Arguments(SubscriptionPath, SubscriptionPath)]
    [Arguments("topic", SubscriptionPath)]
    [Arguments("queue", "queue" + TransferDeadLetterSuffix)]
    [Arguments("topic", "topic" + TransferDeadLetterSuffix)]
    [Arguments(SubscriptionPath, SubscriptionPath + TransferDeadLetterSuffix)]
    [Arguments("topic", SubscriptionPath + TransferDeadLetterSuffix)]
    public async Task Consumer_with_credit_keeps_the_entity(string path, string consumerPath)
    {
        var fixture = CreateEntities(path);
        var (_, consumer) = BrokerFixture.Receive(fixture.GetEntity(consumerPath), credit: 1);

        AdvanceInSteps(fixture, Idle * 3.5);
        await Assert.That(Exists(fixture, path)).IsTrue();

        // The time starts when the consumer stops, not when the timer looks.
        consumer.Close();
        fixture.Clock.Advance(Idle - Moment);
        await Assert.That(Exists(fixture, path)).IsTrue();

        fixture.Clock.Advance(Moment);
        await Assert.That(Exists(fixture, path)).IsFalse();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Time_starts_when_a_consumer_gives_its_credit_back(bool drain)
    {
        var fixture = CreateEntities("queue");
        var (_, consumer) = BrokerFixture.Receive(fixture.GetEntity(), credit: 1);

        AdvanceInSteps(fixture, Idle * 1.5);
        consumer.UpdateCredit(0, drain);
        fixture.Clock.Advance(Idle - Moment);
        await Assert.That(Exists(fixture, "queue")).IsTrue();

        fixture.Clock.Advance(Moment);
        await Assert.That(Exists(fixture, "queue")).IsFalse();
    }

    [Test]
    public async Task Consumer_without_credit_does_not_keep_the_entity()
    {
        var fixture = CreateEntities("queue");
        var (sink, _) = BrokerFixture.Receive(fixture.GetEntity(), credit: 0);

        fixture.Clock.Advance(Idle);

        await Assert.That(Exists(fixture, "queue")).IsFalse();
        await Assert.That(sink.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
    }

    [Test]
    public async Task Caller_that_waits_for_a_session_keeps_the_entity(CancellationToken ct)
    {
        var fixture = new BrokerFixture();
        BrokerFixture.Require(fixture.Namespace.CreateQueue(
            new QueueDescription("queue") { AutoDeleteOnIdle = Idle, RequiresSession = true }));
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var wait = fixture.GetEntity().Sessions!.AcceptAsync(null, Timeout.InfiniteTimeSpan, stop.Token).AsTask();

        AdvanceInSteps(fixture, Idle * 1.5);
        await Assert.That(Exists(fixture, "queue")).IsTrue();

        await stop.CancelAsync();
        await Assert.That(async () => await wait).Throws<OperationCanceledException>();
        fixture.Clock.Advance(Idle - Moment);
        await Assert.That(Exists(fixture, "queue")).IsTrue();

        fixture.Clock.Advance(Moment);
        await Assert.That(Exists(fixture, "queue")).IsFalse();
    }

    [Test]
    public async Task Deletion_removes_messages_and_subqueues_and_closes_consumers()
    {
        var fixture = CreateEntities("queue");
        var entity = fixture.GetEntity();
        var deadLetterQueue = fixture.GetEntity(DeadLetterPath);
        BrokerFixture.Send(entity);
        BrokerFixture.Send(entity);
        var (locking, _) = BrokerFixture.Receive(entity, credit: 1, ReceiveMode.PeekLock);
        BrokerFixture.Require(entity.Settle(locking.Deliveries.Single().LockToken, new Settlement(SettlementKind.DeadLetter)));
        var (sink, _) = BrokerFixture.Receive(deadLetterQueue, credit: 0);

        fixture.Clock.Advance(Idle);

        await Assert.That(BrokerFixture.Send(entity).Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(deadLetterQueue.Peek(0, null, new OutgoingDelivery[1]).Error.Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(fixture.Broker.TryGetEntity(DeadLetterPath, out _)).IsFalse();
        await Assert.That(locking.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(sink.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(0);

        // The name is free again, and the new entity has a time of its own.
        fixture.Clock.Advance(Part);
        fixture.CreateQueue();
        fixture.Clock.Advance(Idle * 10);
        await Assert.That(BrokerFixture.Peek(fixture.GetEntity())).IsEmpty();
    }

    [Test]
    public async Task Idle_topic_takes_its_subscriptions_with_it()
    {
        var fixture = CreateEntities("topic");
        BrokerFixture.Require(fixture.Namespace.CreateSubscription(
            new SubscriptionDescription("topic", "long") { AutoDeleteOnIdle = TimeSpan.FromHours(1) }, null));
        BrokerFixture.Send(fixture.GetEntity("topic"));
        var subscription = fixture.GetEntity(SubscriptionPath);
        var (sink, _) = BrokerFixture.Receive(subscription, credit: 0);

        fixture.Clock.Advance(Idle);

        await Assert.That(Exists(fixture, "topic")).IsFalse();
        await Assert.That(Exists(fixture, SubscriptionPath)).IsFalse();
        await Assert.That(subscription.Peek(0, null, new OutgoingDelivery[1]).Error.Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(sink.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(0);
        await Assert.That(fixture.Timers.Created.Any(timer => timer.IsSet)).IsFalse();
    }

    [Test]
    public async Task Scheduled_messages_and_cancelling_them_do_not_keep_the_topic()
    {
        var fixture = CreateEntities("topic");
        var topic = fixture.GetEntity("topic");
        var options = new SendOptions { ScheduledEnqueueTime = fixture.Clock.GetUtcNow().AddDays(1) };
        var cancelled = topic.Enqueue(TestMessages.CreateText(), options);
        BrokerFixture.Require(cancelled.Error);
        BrokerFixture.Require(topic.Enqueue(TestMessages.CreateText(), options).Error);

        fixture.Clock.Advance(Part);
        BrokerFixture.Require(topic.CancelScheduled([cancelled.SequenceNumber]));
        fixture.Clock.Advance(Idle - Part);

        // The message that is left goes too, and its timer is off.
        await Assert.That(Exists(fixture, "topic")).IsFalse();
        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(0);
        await Assert.That(fixture.Timers.Created.Any(timer => timer.IsSet)).IsFalse();
    }

    [Test]
    public async Task Topic_keeps_the_time_of_a_subscription_that_is_deleted()
    {
        var fixture = new BrokerFixture();
        BrokerFixture.Require(fixture.Namespace.CreateTopic(new TopicDescription("topic") { AutoDeleteOnIdle = Idle * 2 }));
        BrokerFixture.Require(fixture.Namespace.CreateSubscription(
            new SubscriptionDescription("topic", "sub") { AutoDeleteOnIdle = Idle }, null));
        fixture.Clock.Advance(Part);
        BrokerFixture.Peek(fixture.GetEntity(SubscriptionPath));

        // The deletion itself is not an activity, because no client asked for it.
        fixture.Clock.Advance(Idle);
        await Assert.That(Exists(fixture, SubscriptionPath)).IsFalse();
        fixture.Clock.Advance(Idle - Moment);
        await Assert.That(Exists(fixture, "topic")).IsTrue();

        fixture.Clock.Advance(Moment);
        await Assert.That(Exists(fixture, "topic")).IsFalse();
    }

    [Test]
    public async Task Deleting_a_subscription_is_an_activity_of_its_topic()
    {
        var fixture = CreateEntities("topic");

        fixture.Clock.Advance(Part);
        BrokerFixture.Require(fixture.Namespace.DeleteSubscription("topic", "sub"));
        fixture.Clock.Advance(Idle - Moment);
        await Assert.That(Exists(fixture, "topic")).IsTrue();

        fixture.Clock.Advance(Moment);
        await Assert.That(Exists(fixture, "topic")).IsFalse();
    }

    [Test]
    public async Task Topic_keeps_the_time_of_a_use_just_before_its_subscription_is_deleted()
    {
        var clock = new RingingClock();
        var broker = CreateBroker(clock);
        BrokerFixture.Require(broker.Namespace.CreateTopic(new TopicDescription("topic") { AutoDeleteOnIdle = Idle }));
        BrokerFixture.Require(broker.Namespace.CreateSubscription(new SubscriptionDescription("topic", "sub"), null));
        broker.TryGetEntity(SubscriptionPath, out var subscription);

        // The deletion has read the clock, but does not have the namespace lock yet.
        clock.OnRead = () =>
        {
            clock.Advance(Part);
            BrokerFixture.Peek(subscription!);
        };
        BrokerFixture.Require(broker.Namespace.DeleteSubscription("topic", "sub"));

        clock.Advance(Idle - Moment);
        await Assert.That(broker.Namespace.GetTopic("topic")).IsNotNull();

        clock.Advance(Moment);
        await Assert.That(broker.Namespace.GetTopic("topic")).IsNull();
    }

    [Test]
    [Arguments("queue", 7)]
    [Arguments("queue", 20)]
    [Arguments("topic", 7)]
    [Arguments("topic", 20)]
    [Arguments(SubscriptionPath, 7)]
    [Arguments(SubscriptionPath, 20)]
    public async Task Update_moves_the_deadline(string path, int minutes)
    {
        var fixture = CreateEntities(path, TimeSpan.FromMinutes(10));
        var idle = TimeSpan.FromMinutes(minutes);

        fixture.Clock.Advance(Part);
        SetIdle(fixture, path, idle);
        fixture.Clock.Advance(idle - Moment);
        await Assert.That(Exists(fixture, path)).IsTrue();

        fixture.Clock.Advance(Moment);
        await Assert.That(Exists(fixture, path)).IsFalse();
    }

    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    [Arguments(SubscriptionPath)]
    public async Task Default_time_never_deletes_and_sets_no_timer(string path)
    {
        var fixture = CreateEntities(path, idle: null);
        fixture.Clock.Advance(TimeSpan.FromDays(400));

        await Assert.That(Exists(fixture, path)).IsTrue();
        await Assert.That(fixture.Timers.Created).IsEmpty();

        // The same after an update that sets it.
        SetIdle(fixture, path, Idle);
        await Assert.That(fixture.Timers.Created.Single().IsSet).IsTrue();
        SetIdle(fixture, path, TimeSpan.MaxValue);
        await Assert.That(fixture.Timers.Created.Single().IsSet).IsFalse();
    }

    [Test]
    public async Task Time_that_ends_after_the_last_date_sets_no_timer()
    {
        var fixture = CreateEntities("queue", TimeSpan.FromDays(10675199));

        await Assert.That(fixture.Timers.Created).IsEmpty();
    }

    [Test]
    public async Task Long_time_needs_several_waits()
    {
        var idle = TimeSpan.FromDays(100);
        var fixture = CreateEntities("queue", idle);

        fixture.Clock.Advance(idle - Moment);
        await Assert.That(Exists(fixture, "queue")).IsTrue();

        fixture.Clock.Advance(Moment);
        await Assert.That(Exists(fixture, "queue")).IsFalse();
    }

    [Test]
    [Arguments("queue")]
    [Arguments(SubscriptionPath)]
    public async Task Forwarding_entity_is_not_deleted_until_it_stops(string path)
    {
        var fixture = CreateEntities(path);
        fixture.CreateQueue("target");
        SetForwarding(fixture, path, "target");
        await Assert.That(fixture.Timers.Created.Any(timer => timer.IsSet)).IsFalse();

        fixture.Clock.Advance(Idle * 3);
        await Assert.That(Exists(fixture, path)).IsTrue();

        SetForwarding(fixture, path, "");
        fixture.Clock.Advance(Idle - Moment);
        await Assert.That(Exists(fixture, path)).IsTrue();

        fixture.Clock.Advance(Moment);
        await Assert.That(Exists(fixture, path)).IsFalse();
    }

    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    public async Task Forwarded_message_keeps_its_destination(string destination)
    {
        var fixture = CreateEntities(destination);
        BrokerFixture.Require(fixture.Namespace.CreateQueue(new QueueDescription("source") { ForwardTo = destination }));

        fixture.Clock.Advance(Part);
        BrokerFixture.Require(BrokerFixture.Send(fixture.GetEntity("source")));
        fixture.Forward();
        fixture.Clock.Advance(Idle - Moment);
        await Assert.That(Exists(fixture, destination)).IsTrue();

        fixture.Clock.Advance(Moment);
        await Assert.That(Exists(fixture, destination)).IsFalse();
    }

    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    [Arguments(SubscriptionPath)]
    public async Task Deletion_closes_the_consumers_of_the_transfer_dead_letter_subqueue(string path)
    {
        var fixture = CreateEntities(path);
        var failed = fixture.GetEntity(path + TransferDeadLetterSuffix);
        var (sink, _) = BrokerFixture.Receive(failed, credit: 0);

        fixture.Clock.Advance(Idle);

        await Assert.That(sink.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(failed.Peek(0, null, new OutgoingDelivery[1]).Error.Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(Exists(fixture, path + TransferDeadLetterSuffix)).IsFalse();
    }

    [Test]
    public async Task Forwarding_subscription_keeps_its_topic()
    {
        var fixture = CreateEntities("topic");
        fixture.CreateQueue("target");
        SetForwarding(fixture, SubscriptionPath, "target");

        fixture.Clock.Advance(Idle * 3);

        await Assert.That(Exists(fixture, "topic")).IsTrue();
    }

    [Test]
    public async Task One_timer_serves_the_namespace()
    {
        var fixture = new BrokerFixture();
        for (var i = 1; i <= 3; i++)
        {
            BrokerFixture.Require(fixture.Namespace.CreateQueue(new QueueDescription($"queue{i}") { AutoDeleteOnIdle = Idle * i }));
        }

        BrokerFixture.Require(fixture.Namespace.DeleteQueue("queue1"));
        await Assert.That(fixture.Timers.Created.Single().Wait).IsEqualTo(Idle * 2);

        fixture.Clock.Advance(Idle * 2);
        await Assert.That(fixture.Namespace.ListQueues(0, 10).Select(queue => queue.Name)).IsEquivalentTo(["queue3"]);
        await Assert.That(fixture.Timers.Created.Single().Wait).IsEqualTo(Idle);

        fixture.Clock.Advance(Idle);
        await Assert.That(fixture.Timers.Created.Single().IsSet).IsFalse();
    }

    [Test]
    public async Task Activity_at_the_deadline_keeps_the_entity()
    {
        var clock = new RingingClock();
        var broker = CreateBroker(clock);
        BrokerFixture.Require(broker.Namespace.CreateQueue(new QueueDescription("queue") { AutoDeleteOnIdle = Idle }));
        broker.TryGetEntity("queue", out var entity);

        // The timer has rung, but its callback has not looked at the queue yet.
        var result = new BrokerError(BrokerErrorCode.Timeout);
        clock.OnRing = () => result = BrokerFixture.Send(entity!);
        clock.Advance(Idle);
        await Assert.That(result.IsSuccess).IsTrue();
        await Assert.That(broker.Namespace.GetQueue("queue")).IsNotNull();

        clock.OnRing = null;
        clock.Advance(Idle);
        await Assert.That(broker.Namespace.GetQueue("queue")).IsNull();
        await Assert.That(BrokerFixture.Send(entity!).Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
    }

    [Test]
    [Arguments("queue", false)]
    [Arguments("queue", true)]
    [Arguments("topic", true)]
    public async Task Clock_is_only_read_for_an_entity_with_a_time(string path, bool hasTime)
    {
        var clock = new RingingClock();
        var broker = CreateBroker(clock);
        TimeSpan? idle = hasTime ? Idle : null;
        BrokerFixture.Require(broker.Namespace.CreateQueue(new QueueDescription("queue") { AutoDeleteOnIdle = path == "queue" ? idle : null }));
        BrokerFixture.Require(broker.Namespace.CreateTopic(new TopicDescription("topic") { AutoDeleteOnIdle = path == "topic" ? idle : null }));
        BrokerFixture.Require(broker.Namespace.CreateSubscription(new SubscriptionDescription("topic", "sub"), null));
        broker.TryGetEntity(path == "queue" ? DeadLetterPath : $"{SubscriptionPath}/$DeadLetterQueue", out var entity);
        var (_, consumer) = BrokerFixture.Receive(entity!, credit: 1);

        var reads = clock.Reads;
        consumer.UpdateCredit(0, drain: false);
        BrokerFixture.Peek(entity!);
        consumer.Close();

        await Assert.That(clock.Reads - reads).IsEqualTo(hasTime ? 3 : 0);
    }

    [Test]
    [NotInParallel]
    public async Task Recording_an_activity_does_not_allocate()
    {
        var fixture = CreateEntities("queue");
        var entity = fixture.GetEntity();
        var (_, consumer) = BrokerFixture.Receive(entity, credit: 0);
        var destination = new OutgoingDelivery[1];

        var allocated = Allocations.Measure(() =>
        {
            entity.Peek(0, sessionId: null, destination);
            consumer.UpdateCredit(1, drain: false);
            consumer.UpdateCredit(0, drain: false);
        });

        await Assert.That(allocated).IsEqualTo(0);
    }

    /// <summary>
    /// A slow machine does fewer rounds, so its speed does not decide the result. Only a round that does not end fails.
    /// </summary>
    [Test]
    public async Task Use_and_deletion_at_the_same_moment_do_not_block_each_other(CancellationToken ct)
    {
        // Together less than the limit of every test, so that a round that hangs is reported here, with its number.
        var enough = TimeSpan.FromSeconds(30);
        var hang = TimeSpan.FromSeconds(60);
        var started = Stopwatch.GetTimestamp();
        var round = 0;
        for (; round < 300 && (round == 0 || Stopwatch.GetElapsedTime(started) < enough); round++)
        {
            var fixture = new BrokerFixture();
            BrokerFixture.Require(fixture.Namespace.CreateTopic(new TopicDescription("topic") { AutoDeleteOnIdle = Idle }));
            BrokerFixture.Require(fixture.Namespace.CreateSubscription(
                new SubscriptionDescription("topic", "sub") { AutoDeleteOnIdle = round % 2 == 0 ? Idle : null }, null));
            fixture.CreateSubscription(name: "other");
            var topic = fixture.GetEntity("topic");
            var subscription = fixture.GetEntity(SubscriptionPath);
            fixture.Clock.Advance(Idle - Moment);

            using var start = new Barrier(5);
            var advance = Run(() => { fixture.Clock.Advance(Moment); return default; });
            var send = Run(() => BrokerFixture.Send(topic));
            var peek = Run(() => subscription.Peek(0, null, new OutgoingDelivery[1]).Error);
            var update = Run(() => fixture.Namespace.UpdateSubscription(new SubscriptionDescription("topic", "other")).Error);
            var peekFailed = Run(() => fixture.Broker.TryGetEntity("topic" + TransferDeadLetterSuffix, out var failed)
                ? failed.Peek(0, null, new OutgoingDelivery[1]).Error
                : new BrokerError(BrokerErrorCode.EntityNotFound));
            var operations = Task.WhenAll(advance, send, peek, update, peekFailed);
            try
            {
                await operations.WaitAsync(hang, ct);
            }
            catch (TimeoutException) when (!operations.IsCompleted)
            {
                (string Name, Task Task)[] all =
                    [(nameof(advance), advance), (nameof(send), send), (nameof(peek), peek), (nameof(update), update), (nameof(peekFailed), peekFailed)];
                Assert.Fail($"Round {round} did not end. Still running: {string.Join(", ", all.Where(item => !item.Task.IsCompleted).Select(item => item.Name))}.");
            }

            var errors = await operations;

            // An operation finds the entity, or finds that it is deleted. It never finds a part of it.
            foreach (var error in errors)
            {
                await Assert.That(error.IsSuccess || error.Code == BrokerErrorCode.EntityNotFound).IsTrue();
            }

            var isDeleted = fixture.Namespace.GetTopic("topic") is null;
            await Assert.That(BrokerFixture.Send(topic).IsSuccess).IsEqualTo(!isDeleted);
            if (peekFailed.Result.IsSuccess)
            {
                await Assert.That(isDeleted).IsFalse();
            }

            if (send.Result.Code == BrokerErrorCode.EntityNotFound)
            {
                await Assert.That(isDeleted).IsTrue();
            }

            fixture.Clock.Advance(Idle * 2);
            await Assert.That(fixture.Namespace.GetTopic("topic")).IsNull();
            await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(0);

            Task<BrokerError> Run(Func<BrokerError> action) => Task.Factory.StartNew(
                () =>
                {
                    start.SignalAndWait(ct);
                    return action();
                },
                ct, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        }

        Console.WriteLine($"{round} rounds were done.");
    }

    /// <summary>
    /// Lets the timer ring at the right times. In one long step, every callback would already see the time at the end of it.
    /// </summary>
    private static void AdvanceInSteps(BrokerFixture fixture, TimeSpan time)
    {
        for (; time > TimeSpan.Zero; time -= Idle / 2)
        {
            fixture.Clock.Advance(Idle / 2);
        }
    }

    private static void ReceiveNothing(IMessageEntity entity)
    {
        var (_, consumer) = BrokerFixture.Receive(entity, credit: 1);
        consumer.Close();
    }

    private static void DeleteNothing(IMessageEntity entity) =>
        BrokerFixture.Require(entity.DeleteMessages(1, DateTimeOffset.MaxValue, sessionId: null));

    /// <summary>Creates a queue and a topic with a subscription. Only the entity with this path has a time.</summary>
    private static BrokerFixture CreateEntities(string path, TimeSpan? idle)
    {
        var fixture = new BrokerFixture();
        BrokerFixture.Require(fixture.Namespace.CreateQueue(
            new QueueDescription("queue") { AutoDeleteOnIdle = path == "queue" ? idle : null }));
        BrokerFixture.Require(fixture.Namespace.CreateTopic(
            new TopicDescription("topic") { AutoDeleteOnIdle = path == "topic" ? idle : null }));
        BrokerFixture.Require(fixture.Namespace.CreateSubscription(
            new SubscriptionDescription("topic", "sub") { AutoDeleteOnIdle = path == SubscriptionPath ? idle : null }, null));

        return fixture;
    }

    private static Broker CreateBroker(TimeProvider clock) => new(
        new BrokerClocks(clock, new FakeTimeProvider()), BrokerFixture.CreateRewriter(), new FakeMessagePropertyReaderFactory(),
        BrokerFixture.CreateRuleCompiler());

    private static BrokerFixture CreateEntities(string path) => CreateEntities(path, Idle);

    private static bool Exists(BrokerFixture fixture, string path) => fixture.Broker.TryGetEntity(path, out _);

    private static void SetIdle(BrokerFixture fixture, string path, TimeSpan idle) => BrokerFixture.Require(path switch
    {
        "queue" => fixture.Namespace.UpdateQueue(new QueueDescription(path) { AutoDeleteOnIdle = idle }).Error,
        "topic" => fixture.Namespace.UpdateTopic(new TopicDescription(path) { AutoDeleteOnIdle = idle }).Error,
        _ => fixture.Namespace.UpdateSubscription(new SubscriptionDescription("topic", "sub") { AutoDeleteOnIdle = idle }).Error,
    });

    private static void SetForwarding(BrokerFixture fixture, string path, string target) => BrokerFixture.Require(path == "queue"
        ? fixture.Namespace.UpdateQueue(new QueueDescription(path) { ForwardTo = target }).Error
        : fixture.Namespace.UpdateSubscription(new SubscriptionDescription("topic", "sub") { ForwardTo = target }).Error);

    /// <summary>
    /// A clock that counts its reads, and runs an action after a timer has rung and before its callback runs, or once after a read.
    /// </summary>
    private sealed class RingingClock : TimeProvider
    {
        private readonly FakeTimeProvider _clock = new(new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero));

        public Action? OnRing { get; set; }

        public Action? OnRead { get; set; }

        public int Reads { get; private set; }

        public void Advance(TimeSpan time) => _clock.Advance(time);

        public override DateTimeOffset GetUtcNow()
        {
            Reads++;
            var now = _clock.GetUtcNow();
            var action = OnRead;
            OnRead = null;
            action?.Invoke();

            return now;
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            _clock.CreateTimer(
                argument =>
                {
                    OnRing?.Invoke();
                    callback(argument);
                },
                state, dueTime, period);
    }
}
