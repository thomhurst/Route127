using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

public class PeekLockTests
{
    private static readonly TimeSpan LockDuration = EntityFixture.LockDuration;

    [Test]
    public async Task Delivery_has_a_new_token_and_the_end_of_its_lock()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(2);
        fixture.Clock.Advance(TimeSpan.FromSeconds(7));

        var deliveries = fixture.Lock(max: 2);

        await Assert.That(deliveries.Select(delivery => delivery.LockToken).Distinct().Count()).IsEqualTo(2);
        await Assert.That(deliveries.Any(delivery => delivery.LockToken == Guid.Empty)).IsFalse();
        await Assert.That(deliveries.Select(delivery => delivery.LockedUntil).Distinct())
            .IsEquivalentTo([fixture.Clock.GetUtcNow() + LockDuration]);
    }

    [Test]
    public async Task Lock_lasts_on_a_clock_that_advances_with_each_read()
    {
        var fixture = new EntityFixture();
        fixture.Send();
        fixture.Clock.AutoAdvanceAmount = TimeSpan.FromMilliseconds(1);

        var delivery = fixture.Lock().Single();

        fixture.Clock.AutoAdvanceAmount = TimeSpan.Zero;
        await Assert.That(delivery.LockedUntil - fixture.Clock.GetUtcNow()).IsGreaterThan(LockDuration - TimeSpan.FromSeconds(1));
        await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(1);

        fixture.Clock.Advance(delivery.LockedUntil - fixture.Clock.GetUtcNow());
        await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(0);
    }

    [Test]
    public async Task Receive_and_delete_has_no_lock()
    {
        var fixture = new EntityFixture();
        fixture.Send();
        var sink = new RecordingDeliverySink();

        fixture.AddConsumer(sink, credit: 1);

        await Assert.That(sink.Deliveries.Single().LockToken).IsEqualTo(Guid.Empty);
        await Assert.That(sink.Deliveries.Single().LockedUntil).IsEqualTo(default);
        await Assert.That(fixture.Timers.Created).IsEmpty();
    }

    [Test]
    public async Task Refused_delivery_starts_no_lock()
    {
        var fixture = new EntityFixture();
        fixture.Send();

        fixture.AddConsumer(new RecordingDeliverySink { Capacity = 0 }, credit: 1, ReceiveMode.PeekLock);

        await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(0);
        await Assert.That(fixture.Timers.Created).IsEmpty();
    }

    [Test]
    [Arguments(SettlementKind.Complete)]
    [Arguments(SettlementKind.Abandon)]
    [Arguments(SettlementKind.Release)]
    [Arguments(SettlementKind.DeadLetter)]
    [Arguments(SettlementKind.Defer)]
    public async Task Token_works_once(SettlementKind kind)
    {
        var fixture = new EntityFixture();
        fixture.Send();
        var delivery = fixture.Lock().Single();

        await Assert.That(fixture.Settle(delivery, kind)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(fixture.Settle(delivery, kind)).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(fixture.Entity.RenewLock(delivery.LockToken).Error.Code).IsEqualTo(BrokerErrorCode.MessageLockLost);
    }

    [Test]
    [Arguments(SettlementKind.Abandon, 1)]
    [Arguments(SettlementKind.Release, 0)]
    public async Task Old_token_does_not_affect_the_new_lock(SettlementKind kind, int expectedCount)
    {
        var fixture = new EntityFixture();
        fixture.Send();
        var old = fixture.Lock().Single();
        fixture.Settle(old, kind);

        var current = fixture.Lock().Single();

        await Assert.That(current.DeliveryCount).IsEqualTo(expectedCount);
        await Assert.That(current.LockToken).IsNotEqualTo(old.LockToken);
        await Assert.That(fixture.Settle(old, SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([1L]);
        await Assert.That(fixture.Settle(current, SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(fixture.Peek()).IsEmpty();
    }

    [Test]
    public async Task Release_cannot_change_properties()
    {
        var fixture = new EntityFixture();
        fixture.Send();
        var delivery = fixture.Lock().Single();
        var release = new Settlement(SettlementKind.Release) { PropertiesToModify = [new("name", false, false, PropertyValue.FromInt32(1))] };

        await Assert.That(fixture.Settle(delivery, release)).IsEqualTo(BrokerErrorCode.InvalidArgument);
        await Assert.That(fixture.Settle(delivery, SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.None);
    }

    // Unconfirmed: whether LockedUntil itself is still valid.
    [Test]
    [Arguments(-1, BrokerErrorCode.None)]
    [Arguments(0, BrokerErrorCode.MessageLockLost)]
    [Arguments(1, BrokerErrorCode.MessageLockLost)]
    public async Task Lock_is_valid_before_LockedUntil_and_lost_at_it_even_when_the_timer_has_not_rung(long ticksAfter, BrokerErrorCode expected)
    {
        foreach (var renew in new[] { false, true })
        {
            var clock = new SilentClock();
            var rewriter = new FakeMessageRewriter(new FakeMessagePropertyReaderFactory());
            var entity = EntityFixture.CreateQueue(clock, rewriter);
            entity.Enqueue(TestMessages.CreateText(), default);
            var sink = new RecordingDeliverySink();
            entity.AddConsumer(sink, new ConsumerOptions(ReceiveMode.PeekLock)).Value!.UpdateCredit(2, drain: false);
            var delivery = sink.Deliveries.Single();

            clock.Now = delivery.LockedUntil.AddTicks(ticksAfter);
            var result = renew
                ? entity.RenewLock(delivery.LockToken).Error.Code
                : entity.Settle(delivery.LockToken, new Settlement(SettlementKind.Complete)).Code;

            // A lost lock is handled at once: the message goes back to the waiting consumer.
            await Assert.That(result).IsEqualTo(expected);
            await Assert.That(sink.Deliveries.Select(item => item.DeliveryCount))
                .IsEquivalentTo(expected == BrokerErrorCode.None ? [0] : new[] { 0, 1 }, CollectionOrdering.Matching);
        }
    }

    [Test]
    public async Task Lock_that_ends_makes_the_message_available_at_its_original_position()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(3);
        fixture.Lock(max: 2);

        fixture.Clock.Advance(LockDuration - TimeSpan.FromTicks(1));
        await Assert.That(fixture.Lock(max: 1).Numbers()).IsEquivalentTo([3L]);
        fixture.Clock.Advance(TimeSpan.FromMilliseconds(1));

        var again = fixture.Lock(max: 3);
        await Assert.That(again.Numbers()).IsEquivalentTo([1L, 2L], CollectionOrdering.Matching);
        await Assert.That(again.Select(delivery => delivery.DeliveryCount).Distinct()).IsEquivalentTo([1]);
    }

    [Test]
    public async Task More_locks_than_one_group_end_together_in_order()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(1000);
        fixture.Lock(max: 1000);
        var sink = new RecordingDeliverySink();
        fixture.AddConsumer(sink, credit: 1000, ReceiveMode.PeekLock);

        fixture.Clock.Advance(LockDuration);

        await Assert.That(sink.Numbers()).IsEquivalentTo(DeliveryExtensions.Range(1, 1000), CollectionOrdering.Matching);
        await Assert.That(fixture.Timers.Created[0].IsSet).IsTrue();
    }

    // Unconfirmed: whether a lost connection ends the lock early or raises the delivery count. Here it does neither.
    [Test]
    public async Task Messages_of_a_closed_consumer_stay_locked_until_their_locks_end()
    {
        var fixture = new EntityFixture();
        fixture.Send();
        var (first, second) = (new RecordingDeliverySink(), new RecordingDeliverySink());
        var consumer = fixture.AddConsumer(first, credit: 1, ReceiveMode.PeekLock);
        fixture.AddConsumer(second, credit: 1, ReceiveMode.PeekLock);

        consumer.Close();
        await Assert.That(second.Deliveries).IsEmpty();

        fixture.Clock.Advance(LockDuration);
        await Assert.That(second.Deliveries.Single().DeliveryCount).IsEqualTo(1);
    }

    [Test]
    public async Task Any_consumer_can_settle_and_the_receiver_may_be_gone()
    {
        var fixture = new EntityFixture();
        fixture.Send();

        // The consumer of Lock is closed.
        var delivery = fixture.Lock().Single();

        await Assert.That(fixture.Entity.RenewLock(delivery.LockToken).IsSuccess).IsTrue();
        await Assert.That(fixture.Settle(delivery, SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(fixture.Peek()).IsEmpty();
    }

    [Test]
    public async Task Renewed_lock_outlives_its_original_end()
    {
        var fixture = new EntityFixture();
        fixture.Send();
        var delivery = fixture.Lock().Single();
        fixture.Clock.Advance(LockDuration / 2);

        var renewed = fixture.Entity.RenewLock(delivery.LockToken);
        fixture.Clock.Advance(LockDuration / 2);

        await Assert.That(renewed.Value).IsEqualTo(delivery.LockedUntil + (LockDuration / 2));
        await Assert.That(fixture.Lock()).IsEmpty();

        fixture.Clock.Advance(LockDuration / 2);
        await Assert.That(fixture.Lock().Single().DeliveryCount).IsEqualTo(1);
        await Assert.That(fixture.Settle(delivery, SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.MessageLockLost);
    }

    [Test]
    public async Task Shorter_lock_duration_applies_to_new_locks_only()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(3);
        fixture.Lock();
        fixture.Update(queue => queue with { LockDuration = TimeSpan.FromSeconds(5) });
        fixture.Lock();
        fixture.Update(queue => queue with { LockDuration = TimeSpan.FromSeconds(20) });
        fixture.Lock();

        // Each lock is replaced by one of 20 seconds when it ends.
        fixture.Clock.Advance(TimeSpan.FromSeconds(5));
        await Assert.That(fixture.Lock(max: 3).Numbers()).IsEquivalentTo([2L]);
        fixture.Clock.Advance(TimeSpan.FromSeconds(15));
        await Assert.That(fixture.Lock(max: 3).Numbers()).IsEquivalentTo([3L]);
        fixture.Clock.Advance(TimeSpan.FromSeconds(5));
        await Assert.That(fixture.Lock(max: 3).Numbers()).IsEquivalentTo([2L]);
        fixture.Clock.Advance(TimeSpan.FromSeconds(34));
        await Assert.That(fixture.Lock(max: 3).Numbers()).IsEquivalentTo([2L, 3L], CollectionOrdering.Matching);
        fixture.Clock.Advance(TimeSpan.FromSeconds(1));
        await Assert.That(fixture.Lock(max: 3).Numbers()).IsEquivalentTo([1L]);
    }

    [Test]
    public async Task Entity_has_one_timer_that_stops_when_it_rings_and_nothing_is_locked()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(3);
        await Assert.That(fixture.Timers.Created).IsEmpty();

        var deliveries = fixture.Lock(max: 3);
        var timer = fixture.Timers.Created.Single();
        await Assert.That(timer.Wait).IsEqualTo(LockDuration);

        fixture.Settle(deliveries[0], SettlementKind.Complete);
        fixture.Settle(deliveries[1], SettlementKind.Complete);
        await Assert.That(timer.IsSet).IsTrue();
        fixture.Settle(deliveries[2], SettlementKind.Complete);
        fixture.Clock.Advance(LockDuration);
        await Assert.That(timer.Rings).IsEqualTo(1);
        await Assert.That(timer.IsSet).IsFalse();

        // The last lock can also end in the callback.
        fixture.Send();
        fixture.Lock();
        await Assert.That(timer.IsSet).IsTrue();
        fixture.Clock.Advance(LockDuration);
        await Assert.That(timer.Rings).IsEqualTo(2);
        await Assert.That(timer.IsSet).IsFalse();

        // Without a lock it never rings again.
        fixture.Clock.Advance(10 * LockDuration);
        await Assert.That(timer.Rings).IsEqualTo(2);

        // The dead-letter subqueue has never locked a message, so it has no timer.
        await Assert.That(fixture.Timers.Created.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Receiving_and_completing_one_message_at_a_time_does_not_change_the_timer_each_time()
    {
        var fixture = new EntityFixture();
        ReceiveAndComplete(TimeSpan.Zero);
        var timer = fixture.Timers.Created.Single();
        await Assert.That(timer.Changes).IsEqualTo(1);

        // When time passes, it is set again only after it rang, which is about once for each lock duration.
        ReceiveAndComplete(TimeSpan.FromSeconds(1));
        await Assert.That(timer.Rings).IsBetween(9, 11);
        await Assert.That(timer.Changes).IsEqualTo(timer.Rings + 1);

        void ReceiveAndComplete(TimeSpan processing)
        {
            for (var i = 0; i < 600; i++)
            {
                fixture.Send();
                var delivery = fixture.Lock().Single();
                fixture.Clock.Advance(processing);
                fixture.Settle(delivery, SettlementKind.Complete);
            }
        }
    }

    [Test]
    public async Task Lock_after_the_last_one_was_settled_ends_on_time()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(2);
        fixture.Settle(fixture.Lock().Single(), SettlementKind.Complete);

        // The timer is still set for the first lock, and has to be set again when it rings.
        fixture.Clock.Advance(TimeSpan.FromSeconds(10));
        fixture.Lock();
        fixture.Clock.Advance(LockDuration - TimeSpan.FromTicks(1));
        await Assert.That(fixture.Lock()).IsEmpty();
        fixture.Clock.Advance(TimeSpan.FromMilliseconds(1));
        await Assert.That(fixture.Lock().Numbers()).IsEquivalentTo([2L]);
    }

    [Test]
    public async Task Timer_that_rings_too_early_is_set_again()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(2);
        var first = fixture.Lock().Single();
        fixture.Clock.Advance(TimeSpan.FromSeconds(10));
        fixture.Lock();
        fixture.Settle(first, SettlementKind.Complete);

        fixture.Clock.Advance(TimeSpan.FromSeconds(50));
        await Assert.That(fixture.Timers.Created[0].Rings).IsEqualTo(1);
        await Assert.That(fixture.Timers.Created[0].Wait).IsEqualTo(TimeSpan.FromSeconds(10));
        await Assert.That(fixture.Lock()).IsEmpty();

        fixture.Clock.Advance(TimeSpan.FromSeconds(10));
        await Assert.That(fixture.Lock().Numbers()).IsEquivalentTo([2L]);
    }

    [Test]
    [Arguments(1)]
    [Arguments(100)]
    public async Task Settled_locks_leave_a_bounded_number_of_entries(int locked)
    {
        var fixture = new EntityFixture();
        fixture.SendMany(locked);
        fixture.Lock(max: locked - 1);
        var most = 0;

        for (var i = 0; i < 100_000; i++)
        {
            fixture.Settle(fixture.Lock().Single(), SettlementKind.Release);
            most = Math.Max(most, fixture.Entity.LockCounts.Entries);
        }

        await Assert.That(most).IsLessThanOrEqualTo((2 * locked) + LockTracker.MinimumEntries);
        await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(locked - 1);
    }

    [Test]
    public async Task Renewals_leave_a_bounded_number_of_entries()
    {
        var fixture = new EntityFixture();
        fixture.Send();
        var delivery = fixture.Lock().Single();

        for (var i = 0; i < 10_000; i++)
        {
            fixture.Clock.Advance(TimeSpan.FromMilliseconds(1));
            fixture.Entity.RenewLock(delivery.LockToken);
        }

        await Assert.That(fixture.Entity.LockCounts.Entries).IsLessThanOrEqualTo(2 + LockTracker.MinimumEntries);
    }

    [Test]
    public async Task Tracker_gives_memory_back_after_a_peak()
    {
        var tracker = new LockTracker(TimeProvider.System, () => { });
        Guid[] tokens = [.. Enumerable.Range(0, 100_000).Select(_ => Guid.NewGuid())];
        for (var i = 0; i < tokens.Length; i++)
        {
            tracker.Add(tokens[i], new MessageLock(i, i));
        }

        await Assert.That(tracker.Capacity).IsGreaterThanOrEqualTo(2 * tokens.Length);
        foreach (var token in tokens)
        {
            tracker.Remove(token);
        }

        await Assert.That(tracker.Count).IsEqualTo(0);
        await Assert.That(tracker.Capacity).IsLessThan(tokens.Length / 8);
    }

    [Test]
    public async Task Lock_and_complete_allocate_nothing_when_messages_come_and_go()
    {
        const int Messages = 100_000;
        var clock = new SilentClock();
        var entity = EntityFixture.CreateQueue(clock, new FakeMessageRewriter(new FakeMessagePropertyReaderFactory()));
        var sink = new LastDeliverySink();
        entity.AddConsumer(sink, new ConsumerOptions(ReceiveMode.PeekLock)).Value!.UpdateCredit(uint.MaxValue, drain: false);
        var message = TestMessages.CreateText();
        entity.Enqueue(message, default);
        var completed = 0;
        Run(1000);

        // An average, for the reason that StoreMemoryTests gives.
        completed = 0;
        var before = GC.GetAllocatedBytesForCurrentThread();
        Run(Messages);
        var perMessage = (double)(GC.GetAllocatedBytesForCurrentThread() - before) / Messages;

        await Assert.That(completed).IsEqualTo(Messages);
        await Assert.That(perMessage).IsLessThan(1);

        void Run(int count)
        {
            // One message stays locked, so that the entries of the others become stale instead of being cleared.
            for (var i = 0; i < count; i++)
            {
                entity.Enqueue(message, default);
                completed += entity.Settle(sink.Last.LockToken, new Settlement(SettlementKind.Complete)).IsSuccess ? 1 : 0;
            }
        }
    }

    [Test]
    public async Task Complete_racing_with_the_end_of_the_lock_either_completes_or_redelivers()
    {
        const int Rounds = 500;
        const int Messages = 20;
        var fixture = new EntityFixture();
        for (var round = 0; round < Rounds; round++)
        {
            fixture.SendMany(Messages);
            var deliveries = fixture.Lock(max: Messages);
            var results = new BrokerErrorCode[Messages];
            using var start = new Barrier(3);

            await Task.WhenAll(
                Task.Run(() => Complete(0)),
                Task.Run(() => Complete(1)),
                Task.Run(() =>
                {
                    start.SignalAndWait();
                    fixture.Clock.Advance(LockDuration);
                }));

            var redelivered = fixture.Lock(max: Messages);
            var lost = deliveries.Where((_, index) => results[index] == BrokerErrorCode.MessageLockLost).ToArray();
            await Assert.That(results.All(code => code is BrokerErrorCode.None or BrokerErrorCode.MessageLockLost)).IsTrue();
            await Assert.That(redelivered.Numbers()).IsEquivalentTo(lost.Numbers(), CollectionOrdering.Matching);
            await Assert.That(redelivered.All(delivery => delivery.DeliveryCount == 1)).IsTrue();
            foreach (var delivery in redelivered)
            {
                fixture.Settle(delivery, SettlementKind.Complete);
            }

            fixture.Clock.Advance(LockDuration);
            await Assert.That(fixture.Timers.Created[0].IsSet).IsFalse();

            void Complete(int first)
            {
                start.SignalAndWait();
                for (var i = first; i < Messages; i += 2)
                {
                    results[i] = fixture.Settle(deliveries[i], SettlementKind.Complete);
                }
            }
        }
    }

    private sealed class LastDeliverySink : IDeliverySink
    {
        public OutgoingDelivery Last { get; private set; }

        public bool TryDeliver(in OutgoingDelivery delivery)
        {
            Last = delivery;
            return true;
        }

        public void OnDrained()
        {
        }

        public void OnClosed(BrokerError reason)
        {
        }
    }
}
