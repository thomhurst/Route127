using Microsoft.Extensions.Time.Testing;
using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <summary>
/// The rules of https://github.com/thomhurst/Route127/issues/27. <see cref="ExpiryTimeTests"/> has the calculation, and
/// <see cref="ExpiryTrackerTests"/> has the heap of the deadlines.
/// </summary>
public class MessageExpiryTests
{
    private static readonly TimeSpan Minute = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan Tick = TimeSpan.FromTicks(1);

    [Test]
    [Arguments(-1, true)]
    [Arguments(0, false)]
    [Arguments(1, false)]
    public async Task Message_is_delivered_before_its_expiry_time_and_not_at_it(long ticksAfterExpiry, bool isDelivered)
    {
        // Without a receiver, nothing removes the message. With one that has no credit, the timer does.
        foreach (var hasListener in new[] { false, true })
        {
            var fixture = new EntityFixture();
            Send(fixture, Minute);
            if (hasListener)
            {
                fixture.AddConsumer(new RecordingDeliverySink());
            }

            fixture.Clock.Advance(Minute + TimeSpan.FromTicks(ticksAfterExpiry));
            var sink = new RecordingDeliverySink();
            fixture.AddConsumer(sink, credit: 1);

            await Assert.That(sink.Deliveries.Count).IsEqualTo(isDelivered ? 1 : 0);
            await Assert.That(fixture.Peek()).IsEmpty();
        }
    }

    [Test]
    public async Task Dispatch_checks_the_time_itself_when_the_timer_does_not_ring()
    {
        var clock = new SilentClock();
        var queue = EntityFixture.CreateQueue(clock, BrokerFixture.CreateRewriter());
        var (sink, consumer) = BrokerFixture.Receive(queue, credit: 0);
        BrokerFixture.Require(queue.Enqueue(TestMessages.CreateText(), new SendOptions { TimeToLive = Minute }).Error);
        BrokerFixture.Require(BrokerFixture.Send(queue));

        clock.Now += Minute;
        await Assert.That(BrokerFixture.Peek(queue)).IsEquivalentTo([1L, 2L], CollectionOrdering.Matching);
        consumer.UpdateCredit(5, drain: false);

        await Assert.That(sink.Numbers()).IsEquivalentTo([2L]);
        await Assert.That(BrokerFixture.Peek(queue)).IsEmpty();
    }

    [Test]
    [Arguments(null, 60, true)]
    [Arguments(30, 30, false)]
    [Arguments(90, 60, false)]
    public async Task Entity_gives_the_default_and_the_longest_time_to_live(int? own, int expected, bool isHiddenFromPeek)
    {
        var fixture = new EntityFixture();
        fixture.Update(queue => queue with { DefaultMessageTimeToLive = Minute });
        Send(fixture, own is { } seconds ? TimeSpan.FromSeconds(seconds) : null);

        var peeked = fixture.Peek().Single();
        var delivery = fixture.Lock().Single();

        var expiresAt = fixture.Clock.GetUtcNow().AddSeconds(expected);
        await Assert.That(delivery.ExpiresAt).IsEqualTo(expiresAt);
        await Assert.That(peeked.ExpiresAt).IsEqualTo(isHiddenFromPeek ? null : expiresAt);
    }

    [Test]
    public async Task Message_without_a_deadline_has_no_expiry_time_and_needs_no_timer()
    {
        var fixture = new EntityFixture();
        fixture.AddConsumer(new RecordingDeliverySink());
        fixture.Send();
        Send(fixture, TimeSpan.MaxValue);

        await Assert.That(fixture.Timers.Created).IsEmpty();
        await Assert.That(fixture.Entity.ExpiryCounts.Entries).IsEqualTo(0);
        await Assert.That(fixture.Peek().Select(delivery => delivery.ExpiresAt)).IsEquivalentTo(new DateTimeOffset?[] { null, null });
    }

    [Test]
    public async Task New_time_to_live_of_the_entity_applies_to_later_messages()
    {
        var fixture = new EntityFixture();
        fixture.AddConsumer(new RecordingDeliverySink());
        fixture.Send();
        fixture.Update(queue => queue with { DefaultMessageTimeToLive = Minute });
        fixture.Send();

        fixture.Clock.Advance(Minute);

        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([1L]);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Expired_message_is_dropped_or_dead_lettered(bool isDeadLettered)
    {
        var fixture = new EntityFixture();
        SetDeadLettering(fixture, isDeadLettered);
        fixture.AddConsumer(new RecordingDeliverySink());
        Send(fixture, Minute);
        var enqueuedAt = fixture.Clock.GetUtcNow();

        fixture.Clock.Advance(Minute);

        await Assert.That(fixture.Peek()).IsEmpty();
        var dead = TopicFixture.Peek(fixture.DeadLetterQueue);
        await Assert.That(dead.Length).IsEqualTo(isDeadLettered ? 1 : 0);
        if (isDeadLettered)
        {
            await Assert.That((string?)fixture.GetProperty(dead[0].Message, "DeadLetterReason")?.Reference).IsEqualTo("TTLExpiredException");
            await Assert.That((string?)fixture.GetProperty(dead[0].Message, "DeadLetterErrorDescription")?.Reference)
                .IsEqualTo("The message expired and was dead-lettered.");
            await Assert.That((dead[0].EnqueuedTime, dead[0].EnqueuedSequenceNumber, dead[0].DeliveryCount)).IsEqualTo((enqueuedAt, 1L, 0));
        }
    }

    [Test]
    public async Task Dead_lettered_message_never_expires()
    {
        var fixture = new EntityFixture();
        fixture.Update(queue => queue with { DefaultMessageTimeToLive = Minute, DeadLetteringOnMessageExpiration = true });
        Send(fixture, Minute);
        await Assert.That(fixture.Settle(fixture.Lock().Single(), SettlementKind.DeadLetter)).IsEqualTo(BrokerErrorCode.None);
        BrokerFixture.Receive(fixture.DeadLetterQueue, credit: 0);

        fixture.Clock.Advance(TimeSpan.FromDays(1000));

        var delivery = fixture.Lock(entity: fixture.DeadLetterQueue).Single();
        await Assert.That(delivery.ExpiresAt).IsNull();
        await Assert.That(fixture.GetProperty(delivery.Message, "DeadLetterReason")).IsNull();
    }

    [Test]
    [Arguments(SettlementKind.Complete, 0, 0)]
    [Arguments(SettlementKind.Defer, 1, 0)]
    [Arguments(SettlementKind.DeadLetter, 0, 1)]
    [Arguments(SettlementKind.Abandon, 0, 1)]
    [Arguments(SettlementKind.Release, 0, 1)]
    public async Task Locked_message_can_be_settled_after_its_expiry_time_and_expires_when_it_returns(
        SettlementKind kind, int remaining, int deadLettered)
    {
        var fixture = new EntityFixture();
        SetDeadLettering(fixture, true);
        Send(fixture, TimeSpan.FromSeconds(30));
        var delivery = fixture.Lock().Single();
        var sink = new RecordingDeliverySink();
        fixture.AddConsumer(sink, credit: 5);

        fixture.Clock.Advance(TimeSpan.FromSeconds(30));
        await Assert.That(fixture.Peek().Length).IsEqualTo(1);
        await Assert.That(fixture.Settle(delivery, kind)).IsEqualTo(BrokerErrorCode.None);

        await Assert.That(sink.Deliveries).IsEmpty();
        await Assert.That(fixture.Peek().Length).IsEqualTo(remaining);
        await Assert.That(TopicFixture.Peek(fixture.DeadLetterQueue).Length).IsEqualTo(deadLettered);
    }

    // The maximum delivery count is 1, so the message would otherwise be dead-lettered for another reason.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Locked_message_expires_at_once_when_its_lock_is_lost(bool isDeadLettered)
    {
        var fixture = new EntityFixture(maxDeliveryCount: 1);
        SetDeadLettering(fixture, isDeadLettered);
        Send(fixture, TimeSpan.FromSeconds(30));
        fixture.Lock();

        fixture.Clock.Advance(EntityFixture.LockDuration);

        await Assert.That(fixture.Peek()).IsEmpty();
        await Assert.That(TopicFixture.Peek(fixture.DeadLetterQueue)
                .Select(dead => $"{fixture.GetProperty(dead.Message, "DeadLetterReason")?.Reference}"))
            .IsEquivalentTo(isDeadLettered ? ["TTLExpiredException"] : Array.Empty<string>());
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Deferred_message_stays_until_somebody_asks_for_it(bool isDeadLettered)
    {
        var fixture = new EntityFixture();
        SetDeadLettering(fixture, isDeadLettered);
        Send(fixture, Minute);
        fixture.Send();
        foreach (var delivery in fixture.Lock(2))
        {
            fixture.Settle(delivery, SettlementKind.Defer);
        }

        fixture.AddConsumer(new RecordingDeliverySink());
        fixture.Clock.Advance(Minute);
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([1L, 2L], CollectionOrdering.Matching);

        var both = fixture.Entity.ReceiveBySequenceNumber([1, 2], ReceiveMode.PeekLock, null, new OutgoingDelivery[2]);

        await Assert.That(both.Error.Code).IsEqualTo(BrokerErrorCode.MessageNotFound);
        await Assert.That(TopicFixture.Peek(fixture.DeadLetterQueue).Length).IsEqualTo(isDeadLettered ? 1 : 0);
        var received = new OutgoingDelivery[1];
        BrokerFixture.Require(fixture.Entity.ReceiveBySequenceNumber([2], ReceiveMode.PeekLock, null, received));
        await Assert.That(received[0].SequenceNumber).IsEqualTo(2);
    }

    [Test]
    public async Task Deferred_message_that_returns_after_its_expiry_time_is_deferred_again()
    {
        var fixture = new EntityFixture();
        Send(fixture, TimeSpan.FromSeconds(90));
        fixture.Settle(fixture.Lock().Single(), SettlementKind.Defer);
        fixture.Clock.Advance(Minute);
        var received = new OutgoingDelivery[1];
        BrokerFixture.Require(fixture.Entity.ReceiveBySequenceNumber([1], ReceiveMode.PeekLock, null, received));

        fixture.Clock.Advance(TimeSpan.FromSeconds(40));
        await Assert.That(fixture.Settle(received[0], SettlementKind.Abandon)).IsEqualTo(BrokerErrorCode.None);

        await Assert.That(fixture.Peek().Single().State).IsEqualTo(MessageState.Deferred);
    }

    // The time-to-live of the entity is the one at the time of activation, because the message is enqueued then.
    [Test]
    [Arguments(null, 60)]
    [Arguments(30, 30)]
    [Arguments(90, 60)]
    public async Task Scheduled_message_expires_after_it_became_active(int? own, int expected)
    {
        var fixture = new EntityFixture();
        var time = fixture.Clock.GetUtcNow().AddHours(1);
        fixture.AddConsumer(new RecordingDeliverySink());
        var options = new SendOptions { ScheduledEnqueueTime = time, TimeToLive = own is { } seconds ? TimeSpan.FromSeconds(seconds) : null };
        BrokerFixture.Require(fixture.Entity.Enqueue(TestMessages.CreateText(), options).Error);
        fixture.Update(queue => queue with { DefaultMessageTimeToLive = Minute });

        fixture.Clock.Advance(TimeSpan.FromHours(1) - TimeSpan.FromMilliseconds(1));
        var waiting = fixture.Peek().Single();
        await Assert.That((waiting.State, waiting.ExpiresAt)).IsEqualTo((MessageState.Scheduled, null));

        fixture.Clock.Advance(TimeSpan.FromMilliseconds(1));
        await Assert.That(fixture.Lock().Single().ExpiresAt).IsEqualTo(time.AddSeconds(expected));
    }

    [Test]
    public async Task Scheduled_message_that_became_active_is_removed_at_its_expiry_time()
    {
        var fixture = new EntityFixture();
        fixture.AddConsumer(new RecordingDeliverySink());
        BrokerFixture.Require(fixture.Entity.Enqueue(TestMessages.CreateText(), new SendOptions
        {
            ScheduledEnqueueTime = fixture.Clock.GetUtcNow().AddHours(1), TimeToLive = Minute,
        }).Error);

        fixture.Clock.Advance(TimeSpan.FromHours(1) + Minute - TimeSpan.FromMilliseconds(1));
        await Assert.That(fixture.Peek().Length).IsEqualTo(1);
        fixture.Clock.Advance(TimeSpan.FromMilliseconds(1));

        await Assert.That(fixture.Peek()).IsEmpty();
    }

    // Unconfirmed: see docs/compatibility.md.
    [Test]
    public async Task Expired_message_stays_while_nobody_listens()
    {
        var fixture = new EntityFixture();
        SetDeadLettering(fixture, true);
        Send(fixture, Minute);
        BrokerFixture.Receive(fixture.DeadLetterQueue, credit: 0);

        fixture.Clock.Advance(TimeSpan.FromHours(1));

        await Assert.That(fixture.Peek().Length).IsEqualTo(1);
        await Assert.That(fixture.Entity.GetRuntimeInfo()!.Value.ActiveMessageCount).IsEqualTo(1);

        fixture.AddConsumer(new RecordingDeliverySink());

        await Assert.That(fixture.Peek()).IsEmpty();
        await Assert.That(TopicFixture.Peek(fixture.DeadLetterQueue).Length).IsEqualTo(1);
    }

    [Test]
    public async Task Timer_is_only_set_while_somebody_listens_and_a_message_can_expire()
    {
        var fixture = new EntityFixture();
        Send(fixture, TimeSpan.FromHours(2));
        await Assert.That(IsTimerSet()).IsFalse();

        var consumer = fixture.AddConsumer(new RecordingDeliverySink());
        await Assert.That(fixture.Timers.Created.Single().Wait).IsEqualTo(TimeSpan.FromHours(2));
        Send(fixture, TimeSpan.FromHours(1));
        await Assert.That(fixture.Timers.Created.Single().Wait).IsEqualTo(TimeSpan.FromHours(1));

        consumer.Close();
        await Assert.That(IsTimerSet()).IsFalse();

        // The last message with a deadline leaves, and one without stays.
        fixture.AddConsumer(new RecordingDeliverySink());
        await Assert.That(IsTimerSet()).IsTrue();
        BrokerFixture.Receive(fixture.Entity, credit: 2);
        fixture.Send();
        await Assert.That(IsTimerSet()).IsFalse();

        Send(fixture, Minute);
        fixture.Clock.Advance(Minute);
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([3L]);
        await Assert.That(IsTimerSet()).IsFalse();

        bool IsTimerSet() => fixture.Timers.Created.Any(timer => timer.IsSet);
    }

    [Test]
    public async Task Timer_is_off_after_the_status_removed_the_receivers_and_after_the_entity_was_deleted()
    {
        var fixture = new BrokerFixture();
        fixture.CreateTopic();
        fixture.CreateSubscription();
        var subscription = fixture.GetEntity("topic/Subscriptions/sub");
        BrokerFixture.Receive(subscription, credit: 0);
        BrokerFixture.Require(fixture.GetEntity("topic").Enqueue(TestMessages.CreateText(), new SendOptions { TimeToLive = Minute }).Error);
        await Assert.That(fixture.Timers.Created.Single().IsSet).IsTrue();

        SetStatus("ReceiveDisabled");
        await Assert.That(fixture.Timers.Created.Single().IsSet).IsFalse();

        SetStatus("Active");
        BrokerFixture.Receive(subscription, credit: 0);
        await Assert.That(fixture.Timers.Created.Single().IsSet).IsTrue();
        BrokerFixture.Require(fixture.Namespace.DeleteTopic("topic"));
        await Assert.That(fixture.Timers.Created.Single().IsSet).IsFalse();

        void SetStatus(string status) =>
            BrokerFixture.Require(fixture.Namespace.UpdateSubscription(new SubscriptionDescription("topic", "sub") { Status = status }));
    }

    // A timer waits for one day at most, so it rings several times before this deadline.
    [Test]
    public async Task Message_expires_after_100_days()
    {
        var fixture = new EntityFixture();
        fixture.AddConsumer(new RecordingDeliverySink());
        Send(fixture, TimeSpan.FromDays(100));

        fixture.Clock.Advance(TimeSpan.FromDays(100) - TimeSpan.FromMilliseconds(1));
        await Assert.That(fixture.Peek().Length).IsEqualTo(1);
        fixture.Clock.Advance(TimeSpan.FromMilliseconds(1));

        await Assert.That(fixture.Peek()).IsEmpty();
    }

    // More than one group, by the timer and by a dispatch whose timer never rings.
    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Many_messages_expire_in_groups_and_the_next_one_is_delivered(bool isDeadLettered, bool usesTimer)
    {
        const int Count = (3 * MessageExpiry.GroupSize) + 1;
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch.AddYears(50));
        var silent = new SilentClock();
        var queue = EntityFixture.CreateQueue(usesTimer ? clock : silent, BrokerFixture.CreateRewriter());
        queue.Update(
            new EntitySettings((QueueDescription)queue.Description with { DeadLetteringOnMessageExpiration = isDeadLettered }), 0);
        var (sink, consumer) = BrokerFixture.Receive(queue, credit: 0);
        for (var i = 0; i < Count; i++)
        {
            BrokerFixture.Require(queue.Enqueue(TestMessages.CreateText(), new SendOptions { TimeToLive = Minute }).Error);
        }

        BrokerFixture.Require(BrokerFixture.Send(queue));
        clock.Advance(Minute);
        silent.Now += Minute;
        await Assert.That(queue.GetRuntimeInfo()!.Value.ActiveMessageCount).IsEqualTo(usesTimer ? 1 : Count + 1);
        consumer.UpdateCredit(1, drain: false);

        await Assert.That(sink.Numbers()).IsEquivalentTo([Count + 1L]);
        var counts = queue.GetRuntimeInfo()!.Value;
        await Assert.That((counts.ActiveMessageCount, counts.DeadLetterMessageCount)).IsEqualTo((0L, isDeadLettered ? Count : 0L));
    }

    // The dispatch stops after each group. The drain may only end after the message behind all of them was delivered.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Drain_ends_after_the_message_behind_many_expired_ones_is_delivered(bool isDeadLettered)
    {
        const int Count = (3 * MessageExpiry.GroupSize) + 1;
        var clock = new SilentClock();
        var queue = EntityFixture.CreateQueue(clock, BrokerFixture.CreateRewriter());
        queue.Update(
            new EntitySettings((QueueDescription)queue.Description with { DeadLetteringOnMessageExpiration = isDeadLettered }), 0);
        var (sink, consumer) = BrokerFixture.Receive(queue, credit: 0);
        for (var i = 0; i < Count; i++)
        {
            BrokerFixture.Require(queue.Enqueue(TestMessages.CreateText(), new SendOptions { TimeToLive = Minute }).Error);
        }

        BrokerFixture.Require(BrokerFixture.Send(queue));
        clock.Now += Minute;
        consumer.UpdateCredit(2, drain: true);

        await Assert.That(sink.Numbers()).IsEquivalentTo([Count + 1L]);
        await Assert.That(sink.DrainedCalls).IsEqualTo(1);

        // The drain took the credit that was left.
        BrokerFixture.Require(BrokerFixture.Send(queue));
        await Assert.That(sink.Deliveries.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Settled_messages_with_a_long_time_to_live_do_not_make_the_heap_grow()
    {
        var fixture = new EntityFixture();
        var sink = new RecordingDeliverySink();
        fixture.AddConsumer(sink, credit: uint.MaxValue);
        var maximum = 0;
        for (var i = 0; i < 100_000; i++)
        {
            Send(fixture, TimeSpan.FromDays(100));
            maximum = Math.Max(maximum, fixture.Entity.ExpiryCounts.Entries);
        }

        await Assert.That(maximum).IsLessThanOrEqualTo(ExpiryTracker.MinimumEntries + 1);
        await Assert.That(fixture.Entity.ExpiryCounts.Capacity).IsLessThanOrEqualTo(4 * 256);

        // Also when an old message stays, which keeps the others in the heap.
        var other = new EntityFixture();
        Send(other, Minute);
        other.Lock();
        other.AddConsumer(new RecordingDeliverySink(), credit: uint.MaxValue);
        for (var i = 0; i < 100_000; i++)
        {
            Send(other, TimeSpan.FromDays(100));
        }

        await Assert.That(other.Entity.ExpiryCounts.Entries).IsLessThanOrEqualTo(ExpiryTracker.MinimumEntries + 1);
    }

    [Test]
    public async Task Only_messages_that_expire_out_of_order_need_an_entry()
    {
        var fixture = new EntityFixture();
        fixture.Update(queue => queue with { DefaultMessageTimeToLive = TimeSpan.FromHours(1) });
        for (var i = 0; i < 1_000; i++)
        {
            Send(fixture, null);
            Send(fixture, TimeSpan.FromHours(2));
        }

        await Assert.That((fixture.Entity.OrderedDeadlineCount, fixture.Entity.ExpiryCounts)).IsEqualTo((2_000L, (0, 0)));

        Send(fixture, Minute);
        await Assert.That((fixture.Entity.OrderedDeadlineCount, fixture.Entity.ExpiryCounts.Entries)).IsEqualTo((2_000L, 1));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Messages_expire_in_time_after_the_time_to_live_of_the_entity_became_shorter(bool isScheduled)
    {
        var fixture = new EntityFixture();
        fixture.Update(queue => queue with { DefaultMessageTimeToLive = 3 * Minute });
        fixture.AddConsumer(new RecordingDeliverySink());
        Send(fixture, null);
        fixture.Update(queue => queue with { DefaultMessageTimeToLive = Minute });
        if (isScheduled)
        {
            var options = new SendOptions { ScheduledEnqueueTime = fixture.Clock.GetUtcNow() + Minute };
            BrokerFixture.Require(fixture.Entity.Enqueue(TestMessages.CreateText(), options).Error);
            fixture.Clock.Advance(Minute);
        }
        else
        {
            Send(fixture, null);
        }

        await Assert.That(fixture.Peek().Length).IsEqualTo(2);
        fixture.Clock.Advance(Minute);
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([1L]);
        fixture.Clock.Advance(2 * Minute);
        await Assert.That(fixture.Peek()).IsEmpty();
        await Assert.That(fixture.Entity.OrderedDeadlineCount).IsEqualTo(0);
    }

    [Test]
    public async Task Dead_lettered_and_locked_messages_leave_no_deadline_behind()
    {
        var fixture = new EntityFixture();
        fixture.Update(queue => queue with { DefaultMessageTimeToLive = Minute, DeadLetteringOnMessageExpiration = true });
        fixture.AddConsumer(new RecordingDeliverySink());
        Send(fixture, null);
        Send(fixture, null);
        var locked = fixture.Lock().Single();

        // The lock ends at the same time as the time-to-live, so it is settled just before.
        fixture.Clock.Advance(Minute - Tick);
        await Assert.That(fixture.Settle(locked, SettlementKind.DeadLetter)).IsEqualTo(BrokerErrorCode.None);
        fixture.Clock.Advance(Tick);

        await Assert.That(fixture.Peek()).IsEmpty();
        await Assert.That(fixture.Entity.GetRuntimeInfo()!.Value.DeadLetterMessageCount).IsEqualTo(2);
        await Assert.That((fixture.Entity.OrderedDeadlineCount, fixture.DeadLetterQueue.OrderedDeadlineCount)).IsEqualTo((0L, 0L));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Expired_messages_make_room_in_a_full_queue_unless_they_are_dead_lettered(bool isDeadLettered)
    {
        var fixture = new BrokerFixture();
        BrokerFixture.Require(fixture.Namespace.CreateQueue(new QueueDescription("queue") { DeadLetteringOnMessageExpiration = isDeadLettered }));
        await AssertMakesRoomAsync(fixture, fixture.GetEntity(), fixture.GetEntity(), isDeadLettered);
    }

    [Test]
    public async Task Expired_messages_make_room_in_a_full_topic()
    {
        var fixture = new BrokerFixture();
        fixture.CreateTopic();
        fixture.CreateSubscription();
        fixture.CreateSubscription(name: "other");
        await AssertMakesRoomAsync(fixture, fixture.GetEntity("topic"), fixture.GetEntity("topic/Subscriptions/sub"), isDeadLettered: false);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Expired_messages_make_room_in_the_memory_budget(bool requiresDuplicateDetection)
    {
        var fixture = new BrokerFixture(memoryBudgetInBytes: 10_000);
        BrokerFixture.Require(fixture.Namespace.CreateQueue(
            new QueueDescription("queue") { RequiresDuplicateDetection = requiresDuplicateDetection }));
        var queue = fixture.GetEntity();
        var sent = 0;
        while (queue.Enqueue(TestMessages.CreateText(), new SendOptions { TimeToLive = Minute }).Error.IsSuccess)
        {
            sent++;
        }

        fixture.Clock.Advance(Minute);

        await Assert.That(sent).IsGreaterThan(1);
        await Assert.That(queue.Enqueue(TestMessages.CreateText(), new SendOptions { MessageId = "id" }).Error.IsSuccess).IsTrue();
        await Assert.That(BrokerFixture.Peek(queue).Length).IsEqualTo(1);
    }

    [Test]
    [Arguments(null, null, 60, 60)]
    [Arguments(null, 60, null, 60)]
    [Arguments(null, 60, 30, 30)]
    [Arguments(null, 30, 60, 30)]
    [Arguments(90, 60, 80, 60)]
    [Arguments(20, 60, 30, 20)]
    public async Task Subscription_uses_the_smallest_time_to_live(int? own, int? topic, int? subscription, int expected)
    {
        var fixture = new TopicFixture(change: description => description with { DefaultMessageTimeToLive = Seconds(topic) });
        var entity = fixture.Subscribe(new SubscriptionDescription("topic", "sub") { DefaultMessageTimeToLive = Seconds(subscription) });
        BrokerFixture.Require(fixture.Topic.Enqueue(TestMessages.CreateText(), new SendOptions { TimeToLive = Seconds(own) }).Error);

        var (sink, _) = BrokerFixture.Receive(entity, credit: 1, ReceiveMode.PeekLock);

        await Assert.That(sink.Deliveries.Single().ExpiresAt).IsEqualTo(fixture.Broker.Clock.GetUtcNow().AddSeconds(expected));

        static TimeSpan? Seconds(int? value) => value is { } seconds ? TimeSpan.FromSeconds(seconds) : null;
    }

    [Test]
    public async Task Copy_in_each_subscription_expires_on_its_own()
    {
        var fixture = new TopicFixture();
        var dropping = fixture.Subscribe("dropping");
        var deadLettering = fixture.Subscribe(new SubscriptionDescription("topic", "dead-lettering") { DeadLetteringOnMessageExpiration = true });
        var changing = fixture.Subscribe("changing", ("a", FakeRuleEvaluator.MatchAll(
            new PropertyChange("TimeToLive", IsSystem: true, IsRemoval: false, PropertyValue.FromTimeSpan(2 * Minute)))));
        var idle = fixture.Subscribe("idle");
        foreach (var entity in new[] { dropping, deadLettering, changing })
        {
            BrokerFixture.Receive(entity, credit: 0);
        }

        BrokerFixture.Require(fixture.Topic.Enqueue(TestMessages.CreateText(), new SendOptions { TimeToLive = Minute }).Error);
        fixture.Broker.Clock.Advance(Minute);

        await Assert.That(TopicFixture.Peek(dropping)).IsEmpty();
        await Assert.That(TopicFixture.Peek(dropping.DeadLetterQueue!)).IsEmpty();
        await Assert.That(TopicFixture.Peek(deadLettering)).IsEmpty();
        await Assert.That(fixture.Get(TopicFixture.Peek(deadLettering.DeadLetterQueue!).Single(), "DeadLetterReason")).IsEqualTo("TTLExpiredException");
        await Assert.That(TopicFixture.Peek(changing).Length).IsEqualTo(1);
        await Assert.That(TopicFixture.Peek(idle).Length).IsEqualTo(1);

        fixture.Broker.Clock.Advance(Minute);
        await Assert.That(TopicFixture.Peek(changing)).IsEmpty();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Message_of_a_session_expires_like_any_other(bool isDeadLettered)
    {
        var fixture = new SessionFixture();
        fixture.Update(queue => queue with { DeadLetteringOnMessageExpiration = isDeadLettered });
        SendToSession(fixture, "a", Minute);
        fixture.Send("a");
        SendToSession(fixture, "b", Minute);

        var held = fixture.Accept("a");
        var (sink, consumer) = fixture.Receive(held, credit: 0);
        fixture.Clock.Advance(Minute - Tick);
        await Assert.That(fixture.Sessions.RenewLock("a").IsSuccess).IsTrue();
        fixture.Clock.Advance(TimeSpan.FromMilliseconds(1));
        consumer.UpdateCredit(5, drain: false);

        // The session that has nothing else is gone.
        await Assert.That(sink.Numbers()).IsEquivalentTo([2L]);
        await Assert.That(fixture.TryAccept(null).Error.Code).IsEqualTo(BrokerErrorCode.Timeout);
        await Assert.That(fixture.Sessions.Count).IsEqualTo(1);
        await Assert.That(TopicFixture.Peek(fixture.DeadLetterQueue).Length).IsEqualTo(isDeadLettered ? 2 : 0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Next_session_is_not_one_whose_messages_have_all_expired(bool isDeadLettered)
    {
        var fixture = new SessionFixture();
        fixture.Update(queue => queue with { DeadLetteringOnMessageExpiration = isDeadLettered });
        SendToSession(fixture, "expired", Minute);
        fixture.Send("other");

        fixture.Clock.Advance(Minute);

        await Assert.That(fixture.Accept(null).SessionId).IsEqualTo("other");
        await Assert.That(fixture.Peek("expired")).IsEmpty();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Delivered_messages_of_a_session_expire_when_its_lock_ends(bool isReleased)
    {
        var fixture = new SessionFixture();
        fixture.Update(queue => queue with { DeadLetteringOnMessageExpiration = true });
        SendToSession(fixture, "session", TimeSpan.FromSeconds(30));
        fixture.Send();
        var held = fixture.Accept();
        var (sink, _) = fixture.Receive(held, credit: 2);
        await Assert.That(sink.Deliveries.Count).IsEqualTo(2);

        fixture.Clock.Advance(TimeSpan.FromSeconds(30));
        if (isReleased)
        {
            held.Release();
        }
        else
        {
            fixture.Clock.Advance(TimeSpan.FromSeconds(30));
        }

        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([2L]);
        await Assert.That(TopicFixture.Peek(fixture.DeadLetterQueue).Length).IsEqualTo(1);
        await Assert.That(fixture.Accept(null).SessionId).IsEqualTo("session");
    }

    // The expiry time is fixed, and the start of the message lock shows at what time the broker made each delivery.
    [Test]
    public async Task Expiry_that_races_with_receivers_delivers_nothing_late_and_loses_nothing()
    {
        const int Messages = 20_000;
        const int Receivers = 4;
        var fixture = new EntityFixture();
        SetDeadLettering(fixture, true);
        var sinks = Enumerable.Range(0, Receivers).Select(_ => new RecordingDeliverySink()).ToArray();
        using var barrier = new Barrier(Receivers + 2);
        var sent = 0;

        var sender = Task.Run(() =>
        {
            barrier.SignalAndWait();
            for (var i = 0; i < Messages; i++)
            {
                Send(fixture, TimeSpan.FromMilliseconds(1 + (i % 5)));
                Volatile.Write(ref sent, i + 1);
            }
        });
        var clock = Task.Run(() =>
        {
            barrier.SignalAndWait();

            // One millisecond for each message, so that no lock ends before the last one is sent. A lock that ends early because its
            // receiver waited could otherwise return a message that has not expired.
            for (var elapsed = 0; elapsed < Messages; elapsed++)
            {
                SpinWait.SpinUntil(() => Volatile.Read(ref sent) > elapsed);
                fixture.Clock.Advance(TimeSpan.FromMilliseconds(1));
            }
        });
        var receivers = sinks.Select(sink => Task.Run(() =>
        {
            barrier.SignalAndWait();
            while (Volatile.Read(ref sent) < Messages)
            {
                fixture.AddConsumer(sink, credit: 3, ReceiveMode.PeekLock).Close();
            }
        }));
        await Task.WhenAll([sender, clock, .. receivers]);

        var deliveries = sinks.SelectMany(sink => sink.Deliveries).ToArray();
        await Assert.That(deliveries.Count(delivery => delivery.LockedUntil - EntityFixture.LockDuration >= delivery.ExpiresAt)).IsEqualTo(0);
        await Assert.That(deliveries.Select(delivery => delivery.SequenceNumber).Distinct().Count()).IsEqualTo(deliveries.Length);

        // Nothing was settled. So every message expires, at the latest when its lock ends, and is dead-lettered once.
        fixture.AddConsumer(new RecordingDeliverySink());
        fixture.Clock.Advance(EntityFixture.LockDuration);
        var counts = fixture.Entity.GetRuntimeInfo()!.Value;
        await Assert.That((counts.ActiveMessageCount, counts.DeadLetterMessageCount)).IsEqualTo((0L, (long)Messages));
    }

    private static async Task AssertMakesRoomAsync(BrokerFixture fixture, IMessageEntity target, IMessageEntity store, bool isDeadLettered)
    {
        var large = TopicFixture.CreateLarge(megabytes: 256);
        for (var i = 0; i < 4; i++)
        {
            BrokerFixture.Require(target.Enqueue(large, new SendOptions { TimeToLive = Minute }).Error);
        }

        await Assert.That(BrokerFixture.Send(target).Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        fixture.Clock.Advance(Minute);

        await Assert.That(BrokerFixture.Send(target).Code).IsEqualTo(isDeadLettered ? BrokerErrorCode.QuotaExceeded : BrokerErrorCode.None);
        await Assert.That(BrokerFixture.Peek(store).Length).IsEqualTo(isDeadLettered ? 4 : 1);
    }

    private static void Send(EntityFixture fixture, TimeSpan? timeToLive) =>
        BrokerFixture.Require(fixture.Entity.Enqueue(TestMessages.CreateText(), new SendOptions { TimeToLive = timeToLive }).Error);

    private static void SendToSession(SessionFixture fixture, string sessionId, TimeSpan timeToLive) => BrokerFixture.Require(
        fixture.Entity.Enqueue(TestMessages.CreateText(), new SendOptions { SessionId = sessionId, TimeToLive = timeToLive }).Error);

    private static void SetDeadLettering(EntityFixture fixture, bool isEnabled) =>
        fixture.Update(queue => queue with { DeadLetteringOnMessageExpiration = isEnabled });
}
