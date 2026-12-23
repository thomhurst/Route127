using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <summary>Deferred messages in a queue without sessions. The rules are in https://github.com/thomhurst/Route127/issues/29.</summary>
public class DeferralTests
{
    private static readonly PropertyChange Change = new("name", IsSystem: false, IsRemoval: false, PropertyValue.FromInt32(1));

    [Test]
    public async Task Deferred_message_is_set_aside_but_stays_visible_and_active()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue();
        var entity = fixture.GetEntity();
        BrokerFixture.Send(entity);
        var (locked, lockedConsumer) = BrokerFixture.Receive(entity, credit: 1, ReceiveMode.PeekLock);
        lockedConsumer.Close();
        var (waiting, _) = BrokerFixture.Receive(entity, credit: 5);

        BrokerFixture.Require(entity.Settle(locked.Deliveries.Single().LockToken, new Settlement(SettlementKind.Defer)));

        var peeked = new OutgoingDelivery[2];
        await Assert.That(entity.Peek(0, null, peeked).Value).IsEqualTo(1);
        await Assert.That(peeked[0].State).IsEqualTo(MessageState.Deferred);
        await Assert.That(peeked[0].SequenceNumber).IsEqualTo(1);
        await Assert.That(fixture.Namespace.GetRuntimeInfo("queue")!.Value.ActiveMessageCount).IsEqualTo(1);
        await Assert.That(waiting.Deliveries).IsEmpty();
    }

    [Test]
    public async Task Normal_consumer_gets_only_the_messages_around_a_deferred_one()
    {
        var fixture = new EntityFixture();
        Defer(fixture, count: 3, 2);

        await Assert.That(Join(fixture.Lock(max: 5).Numbers())).IsEqualTo("1,3");
    }

    [Test]
    [Arguments(SettlementKind.Complete, "")]
    [Arguments(SettlementKind.DeadLetter, "")]
    [Arguments(SettlementKind.Abandon, "2")]
    [Arguments(SettlementKind.Defer, "2")]
    [Arguments(SettlementKind.Release, "1")]
    public async Task Settling_a_fetched_message_removes_it_or_defers_it_again(SettlementKind kind, string expectedCount)
    {
        var fixture = new EntityFixture();
        Defer(fixture, count: 1, 1);
        var waiting = new RecordingDeliverySink();
        fixture.AddConsumer(waiting, credit: 5);
        var fetched = Fetch(fixture, 1).Single();

        await Assert.That(fetched.DeliveryCount).IsEqualTo(1);
        await Assert.That(fetched.State).IsEqualTo(MessageState.Deferred);
        await Assert.That(fetched.LockedUntil).IsEqualTo(fixture.Clock.GetUtcNow() + EntityFixture.LockDuration);
        await Assert.That(fixture.Settle(fetched, kind)).IsEqualTo(BrokerErrorCode.None);

        await Assert.That(waiting.Deliveries).IsEmpty();
        await Assert.That(Join(fixture.Peek().Select(item => item.DeliveryCount))).IsEqualTo(expectedCount);
        await Assert.That(fixture.Settle(fetched, kind)).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(0);
        if (expectedCount.Length > 0)
        {
            await Assert.That(Join(Fetch(fixture, 1).Select(item => item.DeliveryCount))).IsEqualTo(expectedCount);
        }
        else
        {
            await Assert.That(TryFetch(fixture, 1)).IsEqualTo(BrokerErrorCode.MessageNotFound);
        }
    }

    [Test]
    public async Task Dead_lettered_message_keeps_its_count_and_is_no_longer_deferred()
    {
        var fixture = new EntityFixture();
        Defer(fixture, count: 1, 1);
        var settlement = new Settlement(SettlementKind.DeadLetter) { DeadLetterReason = "reason", PropertiesToModify = [Change] };

        await Assert.That(fixture.Settle(Fetch(fixture, 1).Single(), settlement)).IsEqualTo(BrokerErrorCode.None);

        var moved = fixture.Lock(entity: fixture.DeadLetterQueue).Single();
        await Assert.That(moved.DeliveryCount).IsEqualTo(1);
        await Assert.That(moved.State).IsEqualTo(MessageState.Active);
        await Assert.That(fixture.GetProperty(moved.Message, "name")).IsEqualTo(PropertyValue.FromInt32(1));
        await Assert.That(fixture.GetProperty(moved.Message, "DeadLetterReason")).IsEqualTo(PropertyValue.FromString("reason"));
    }

    [Test]
    [Arguments(SettlementKind.Defer, false)]
    [Arguments(SettlementKind.Defer, true)]
    [Arguments(SettlementKind.Abandon, true)]
    public async Task Changed_properties_are_in_the_fetched_message(SettlementKind kind, bool isFetchedBefore)
    {
        var fixture = new EntityFixture();
        if (isFetchedBefore)
        {
            Defer(fixture, count: 1, 1);
        }
        else
        {
            fixture.Send();
        }

        var held = (isFetchedBefore ? Fetch(fixture, 1) : fixture.Lock()).Single();
        await Assert.That(fixture.Settle(held, new Settlement(kind) { PropertiesToModify = [Change] })).IsEqualTo(BrokerErrorCode.None);

        await Assert.That(fixture.GetProperty(Fetch(fixture, 1).Single().Message, "name")).IsEqualTo(PropertyValue.FromInt32(1));
    }

    [Test]
    public async Task Lock_that_ends_while_properties_change_is_lost()
    {
        var rewriter = new CallbackRewriter();
        var fixture = new EntityFixture(rewriter: rewriter);
        fixture.Send();
        var delivery = fixture.Lock().Single();
        rewriter.OnApply = () => fixture.Clock.Advance(EntityFixture.LockDuration);

        var result = fixture.Settle(delivery, new Settlement(SettlementKind.Defer) { PropertiesToModify = [Change] });

        await Assert.That(result).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(fixture.Peek().Single().State).IsEqualTo(MessageState.Active);
    }

    [Test]
    public async Task Deferring_never_dead_letters_but_a_failed_normal_delivery_does()
    {
        var fixture = new EntityFixture(maxDeliveryCount: 2);
        Defer(fixture, count: 1, 1);
        foreach (var kind in new[] { SettlementKind.Abandon, SettlementKind.Defer, SettlementKind.Abandon })
        {
            fixture.Settle(Fetch(fixture, 1).Single(), kind);
        }

        Fetch(fixture, 1);
        fixture.Clock.Advance(EntityFixture.LockDuration);

        await Assert.That(fixture.Peek().Single().DeliveryCount).IsEqualTo(5);
        await Assert.That(fixture.DeadLetterQueue.Peek(0, null, new OutgoingDelivery[1]).Value).IsEqualTo(0);
    }

    [Test]
    public async Task Lock_that_ends_defers_the_message_again_also_when_a_consumer_waits()
    {
        var fixture = new EntityFixture();
        Defer(fixture, count: 1, 1);
        var waiting = new RecordingDeliverySink();
        fixture.AddConsumer(waiting, credit: 5);
        var fetched = Fetch(fixture, 1).Single();

        fixture.Clock.Advance(EntityFixture.LockDuration);

        await Assert.That(waiting.Deliveries).IsEmpty();
        await Assert.That(fixture.Settle(fetched, SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(Fetch(fixture, 1).Single().DeliveryCount).IsEqualTo(2);
    }

    [Test]
    public async Task Message_whose_lock_is_over_can_be_fetched_before_the_timer_rings()
    {
        // More than one group of locks ends at once.
        const int Count = 150;
        var clock = new SilentClock();
        var entity = EntityFixture.CreateQueue(clock, BrokerFixture.CreateRewriter());
        var numbers = DeliveryExtensions.Range(1, Count);
        for (var i = 0; i < Count; i++)
        {
            BrokerFixture.Require(BrokerFixture.Send(entity));
        }

        foreach (var delivery in BrokerFixture.Receive(entity, Count, ReceiveMode.PeekLock).Sink.Deliveries)
        {
            BrokerFixture.Require(entity.Settle(delivery.LockToken, new Settlement(SettlementKind.Defer)));
        }

        var first = new OutgoingDelivery[Count];
        BrokerFixture.Require(entity.ReceiveBySequenceNumber(numbers, ReceiveMode.PeekLock, null, first));
        clock.Now = first[0].LockedUntil;
        var second = new OutgoingDelivery[Count];

        await Assert.That(entity.ReceiveBySequenceNumber(numbers, ReceiveMode.PeekLock, null, second).Value).IsEqualTo(Count);
        await Assert.That(second.All(item => item.DeliveryCount == 2)).IsTrue();
        await Assert.That(entity.LockCounts.Locks).IsEqualTo(Count);
    }

    [Test]
    public async Task Lock_of_a_fetched_message_can_be_renewed()
    {
        var fixture = new EntityFixture();
        Defer(fixture, count: 1, 1);
        var fetched = Fetch(fixture, 1).Single();
        fixture.Clock.Advance(EntityFixture.LockDuration / 2);

        var end = fixture.Entity.RenewLock(fetched.LockToken).Value;
        fixture.Clock.Advance(EntityFixture.LockDuration - TimeSpan.FromSeconds(1));

        await Assert.That(end).IsEqualTo(fetched.LockedUntil + (EntityFixture.LockDuration / 2));
        await Assert.That(fixture.Settle(fetched, SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.None);
    }

    [Test]
    [Arguments(ReceiveMode.PeekLock)]
    [Arguments(ReceiveMode.ReceiveAndDelete)]
    public async Task Messages_are_returned_in_the_order_of_the_request(ReceiveMode mode)
    {
        var fixture = new EntityFixture();
        Defer(fixture, count: 5, 1, 2, 3, 5);
        var destination = new OutgoingDelivery[4];

        var result = fixture.Entity.ReceiveBySequenceNumber([5, 1, 3], mode, null, destination);

        await Assert.That(result.Value).IsEqualTo(3);
        await Assert.That(Join(destination.Numbers())).IsEqualTo("5,1,3,0");
        await Assert.That(destination[..3].All(item => item.LockToken != Guid.Empty)).IsEqualTo(mode == ReceiveMode.PeekLock);
        await Assert.That(destination[..3].All(item => item.LockedUntil == default)).IsEqualTo(mode == ReceiveMode.ReceiveAndDelete);
        await Assert.That(destination[..3].Select(item => item.LockToken).Distinct().Count()).IsEqualTo(mode == ReceiveMode.PeekLock ? 3 : 1);
        await Assert.That(Join(fixture.Peek().Numbers())).IsEqualTo(mode == ReceiveMode.PeekLock ? "1,2,3,4,5" : "2,4");
    }

    [Test]
    [Arguments(ReceiveMode.PeekLock)]
    [Arguments(ReceiveMode.ReceiveAndDelete)]
    public async Task Request_with_one_bad_number_changes_nothing(ReceiveMode mode)
    {
        // 1 to 3 are deferred, 4 is active, 5 is locked, 6 is deferred and fetched, and 2 occurs twice.
        var fixture = new EntityFixture();
        Defer(fixture, count: 6, 1, 2, 3, 6);
        fixture.Settle(fixture.Lock(max: 2)[0], SettlementKind.Release);
        Fetch(fixture, 6);
        var before = fixture.Peek();

        foreach (var bad in new long[] { 4, 5, 6, 2, 7, 0, -1, long.MaxValue, long.MinValue })
        {
            var destination = new OutgoingDelivery[4];
            var result = fixture.Entity.ReceiveBySequenceNumber([1, 2, bad, 3], mode, null, destination);

            await Assert.That(result.Error.Code).IsEqualTo(BrokerErrorCode.MessageNotFound);
            await Assert.That(result.Value).IsEqualTo(0);
            await Assert.That(destination.All(item => item == default)).IsTrue();
        }

        await Assert.That(fixture.Peek().SequenceEqual(before)).IsTrue();
        await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(2);
        await Assert.That(Join(Fetch(fixture, 1, 2, 3).Numbers())).IsEqualTo("1,2,3");
    }

    [Test]
    public async Task Invalid_requests_are_refused()
    {
        var fixture = new EntityFixture();
        Defer(fixture, count: 1, 1);
        BrokerErrorCode Receive(string? sessionId, params long[] numbers) =>
            fixture.Entity.ReceiveBySequenceNumber(numbers, ReceiveMode.PeekLock, sessionId, new OutgoingDelivery[1]).Error.Code;

        await Assert.That(Receive(null)).IsEqualTo(BrokerErrorCode.InvalidArgument);
        await Assert.That(Receive("session", 1)).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(() => Receive(null, 1, 1)).Throws<ArgumentOutOfRangeException>();
        fixture.Update(queue => queue with { Status = "ReceiveDisabled" });
        await Assert.That(Receive(null, 1)).IsEqualTo(BrokerErrorCode.EntityDisabled);
    }

    [Test]
    public async Task Message_in_the_dead_letter_queue_can_be_deferred()
    {
        var fixture = new EntityFixture();
        fixture.Send();
        fixture.Settle(fixture.Lock().Single(), SettlementKind.DeadLetter);
        var subqueue = fixture.DeadLetterQueue;

        BrokerFixture.Require(subqueue.Settle(fixture.Lock(entity: subqueue).Single().LockToken, new Settlement(SettlementKind.Defer)));

        await Assert.That(fixture.Lock(entity: subqueue)).IsEmpty();
        var destination = new OutgoingDelivery[1];
        await Assert.That(subqueue.ReceiveBySequenceNumber([1], ReceiveMode.PeekLock, null, destination).Value).IsEqualTo(1);
        await Assert.That(subqueue.Settle(destination[0].LockToken, new Settlement(SettlementKind.Complete)).IsSuccess).IsTrue();
    }

    [Test]
    public async Task Deleting_the_entity_removes_deferred_messages()
    {
        var fixture = new EntityFixture();
        Defer(fixture, count: 2, 1, 2);
        var fetched = Fetch(fixture, 1).Single();

        fixture.Entity.Delete().Finish();

        await Assert.That(fixture.Entity.SizeInBytes).IsEqualTo(0);
        await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(0);
        await Assert.That(TryFetch(fixture, 2)).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(fixture.Settle(fetched, SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.EntityNotFound);
    }

    [Test]
    [Arguments(ReceiveMode.PeekLock)]
    [Arguments(ReceiveMode.ReceiveAndDelete)]
    public async Task Deferred_message_of_a_subscription_frees_the_topic_when_it_is_removed(ReceiveMode mode)
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe("sub");
        fixture.Send();
        var held = BrokerFixture.Receive(subscription, credit: 1, ReceiveMode.PeekLock).Sink.Deliveries.Single();
        BrokerFixture.Require(subscription.Settle(held.LockToken, new Settlement(SettlementKind.Defer) { PropertiesToModify = [Change] }));
        var destination = new OutgoingDelivery[1];

        await Assert.That(fixture.Namespace.GetRuntimeInfo("topic")!.Value.SizeInBytes).IsGreaterThan(0);
        await Assert.That(subscription.ReceiveBySequenceNumber([held.SequenceNumber], mode, null, destination).Value).IsEqualTo(1);
        if (mode == ReceiveMode.PeekLock)
        {
            BrokerFixture.Require(subscription.Settle(destination[0].LockToken, new Settlement(SettlementKind.Complete)));
        }

        await Assert.That(fixture.Namespace.GetRuntimeInfo("topic")!.Value.SizeInBytes).IsEqualTo(0);
        await Assert.That(subscription.SizeInBytes).IsEqualTo(0);
    }

    [Test]
    [Arguments(ReceiveMode.PeekLock)]
    [Arguments(ReceiveMode.ReceiveAndDelete)]
    public async Task Only_one_of_two_concurrent_requests_gets_a_message(ReceiveMode mode)
    {
        const int Count = 2_000;
        var fixture = new EntityFixture();
        Defer(fixture, Count, DeliveryExtensions.Range(1, Count));
        using var barrier = new Barrier(2);
        BrokerErrorCode[] Run()
        {
            var codes = new BrokerErrorCode[Count];
            var destination = new OutgoingDelivery[1];
            for (var i = 0; i < Count; i++)
            {
                barrier.SignalAndWait();
                codes[i] = fixture.Entity.ReceiveBySequenceNumber([i + 1], mode, null, destination).Error.Code;
            }

            return codes;
        }

        var results = await Task.WhenAll(
            Task.Factory.StartNew(Run, TaskCreationOptions.LongRunning), Task.Factory.StartNew(Run, TaskCreationOptions.LongRunning));

        var pairs = results[0].Zip(results[1], (a, b) => (Low: a < b ? a : b, High: a < b ? b : a)).Distinct();
        await Assert.That(pairs.Single()).IsEqualTo((BrokerErrorCode.None, BrokerErrorCode.MessageNotFound));
    }

    /// <summary>Sends messages to an empty queue and defers the given ones. The others are available.</summary>
    private static void Defer(EntityFixture fixture, int count, params long[] deferred)
    {
        fixture.SendMany(count);
        foreach (var delivery in fixture.Lock(count))
        {
            fixture.Settle(delivery, deferred.Contains(delivery.SequenceNumber) ? SettlementKind.Defer : SettlementKind.Release);
        }
    }

    private static OutgoingDelivery[] Fetch(EntityFixture fixture, params long[] numbers)
    {
        var destination = new OutgoingDelivery[numbers.Length];
        BrokerFixture.Require(fixture.Entity.ReceiveBySequenceNumber(numbers, ReceiveMode.PeekLock, null, destination));

        return destination;
    }

    private static BrokerErrorCode TryFetch(EntityFixture fixture, long number) =>
        fixture.Entity.ReceiveBySequenceNumber([number], ReceiveMode.PeekLock, null, new OutgoingDelivery[1]).Error.Code;

    private static string Join<T>(IEnumerable<T> values) => string.Join(',', values);
}
