using System.Collections.Concurrent;
using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

public class DeadLetterTests
{
    private static readonly PropertyChange[] Changes = [Set("custom", PropertyValue.FromInt32(5))];

    [Test]
    [Arguments(EntityKind.Queue, "orders")]
    [Arguments(EntityKind.Subscription, "events/Subscriptions/audit")]
    public async Task Queue_and_subscription_have_a_dead_letter_subqueue(EntityKind kind, string path)
    {
        var fixture = new EntityFixture();
        var settings = new EntitySettings(fixture.Entity.Description);
        var clocks = new BrokerClocks(fixture.Clock, fixture.Clock);

        var entity = new MessageEntity(
            5, path, kind, settings, clocks, fixture.Rewriter, EntityFixture.CreateForwarding(clocks), createdTicks: 0, TestSize.Create());
        var subqueue = entity.DeadLetterQueue!;

        await Assert.That(subqueue.Path).IsEqualTo(path + "/$DeadLetterQueue");
        await Assert.That(subqueue.Kind).IsEqualTo(EntityKind.DeadLetterQueue);
        await Assert.That(subqueue.Id).IsGreaterThan(entity.Id);
        await Assert.That(subqueue.DeadLetterQueue).IsNull();
        await Assert.That(subqueue.Sessions).IsNull();
    }

    // Unconfirmed: whether a message gets a new sequence number in the dead-letter subqueue.
    [Test]
    public async Task Dead_lettered_message_keeps_its_values_and_gets_a_new_number()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(4);
        var message = TestMessages.CreateText("dead");
        fixture.Send(message);
        fixture.Settle(fixture.Lock(max: 5)[4], SettlementKind.Abandon);
        var delivery = fixture.Lock().Single();
        fixture.Clock.Advance(TimeSpan.FromSeconds(3));

        fixture.Settle(delivery, SettlementKind.DeadLetter);

        var dead = fixture.Lock(entity: fixture.DeadLetterQueue).Single();
        await Assert.That(dead.Message).IsSameReferenceAs(message);
        await Assert.That(dead.SequenceNumber).IsEqualTo(1);
        await Assert.That(dead.EnqueuedSequenceNumber).IsEqualTo(5);
        await Assert.That(dead.EnqueuedTime).IsEqualTo(delivery.EnqueuedTime);
        await Assert.That(dead.DeliveryCount).IsEqualTo(1);
        await Assert.That(fixture.Rewriter.Rewrites).IsEmpty();
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([1L, 2L, 3L, 4L], CollectionOrdering.Matching);
        await Assert.That(fixture.Entity.SizeInBytes).IsEqualTo(16);
        await Assert.That(fixture.DeadLetterQueue.SizeInBytes).IsEqualTo(4);
    }

    [Test]
    public async Task Property_that_is_not_text_keeps_its_type_under_the_reason_key()
    {
        var fixture = new EntityFixture();
        fixture.Send();

        fixture.Settle(fixture.Lock().Single(), new Settlement(SettlementKind.DeadLetter)
        {
            PropertiesToModify = [Set("DeadLetterReason", PropertyValue.FromInt32(42)), Set("nothing", default)],
        });

        var message = fixture.DeadLetterQueue.PeekOne().Message;
        await Assert.That(fixture.GetProperty(message, "DeadLetterReason")).IsEqualTo(PropertyValue.FromInt32(42));
        await Assert.That(fixture.GetProperty(message, "DeadLetterErrorDescription")).IsNull();
        await Assert.That(fixture.GetProperty(message, "nothing")).IsEqualTo(default(PropertyValue));
    }

    [Test]
    [Arguments(1)]
    [Arguments(3)]
    public async Task Locks_that_end_too_often_dead_letter_the_message_with_a_reason(int maxDeliveryCount)
    {
        var fixture = new EntityFixture(maxDeliveryCount);
        fixture.SendMany(2);
        var dead = new RecordingDeliverySink();
        fixture.DeadLetterQueue.AddConsumer(dead, new ConsumerOptions(ReceiveMode.PeekLock)).Value!.UpdateCredit(5, drain: false);

        for (var count = 0; count < maxDeliveryCount; count++)
        {
            await Assert.That(fixture.Lock(max: 2).Select(delivery => delivery.DeliveryCount)).IsEquivalentTo([count, count]);
            await Assert.That(dead.Deliveries).IsEmpty();
            fixture.Clock.Advance(EntityFixture.LockDuration);
        }

        await Assert.That(fixture.Peek()).IsEmpty();
        await Assert.That(dead.Deliveries.Select(delivery => delivery.EnqueuedSequenceNumber)).IsEquivalentTo([1L, 2L], CollectionOrdering.Matching);
        await Assert.That(dead.Deliveries[0].DeliveryCount).IsEqualTo(maxDeliveryCount);
        await Assert.That(fixture.GetProperty(dead.Deliveries[0].Message, "DeadLetterReason"))
            .IsEqualTo(PropertyValue.FromString("MaxDeliveryCountExceeded"));
        await Assert.That(fixture.GetProperty(dead.Deliveries[0].Message, "DeadLetterErrorDescription"))
            .IsEqualTo(PropertyValue.FromString($"Message could not be consumed after {maxDeliveryCount} delivery attempts."));
        await Assert.That(fixture.Timers.Created[0].IsSet).IsFalse();
        await Assert.That(fixture.Timers.Created[1].IsSet).IsTrue();
    }

    [Test]
    public async Task Late_settlement_can_be_the_last_failed_delivery()
    {
        var fixture = new EntityFixture(maxDeliveryCount: 1);
        fixture.Send();
        var delivery = fixture.Lock().Single();
        fixture.Clock.Advance(EntityFixture.LockDuration);

        await Assert.That(fixture.Settle(delivery, SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(fixture.DeadLetterQueue.PeekOne().DeliveryCount).IsEqualTo(1);
    }

    [Test]
    public async Task Last_abandon_keeps_its_property_changes()
    {
        var fixture = new EntityFixture(maxDeliveryCount: 1);
        fixture.Send();

        fixture.Settle(fixture.Lock().Single(), new Settlement(SettlementKind.Abandon) { PropertiesToModify = Changes });

        var message = fixture.DeadLetterQueue.PeekOne().Message;
        await Assert.That(fixture.GetProperty(message, "custom")).IsEqualTo(PropertyValue.FromInt32(5));
        await Assert.That(fixture.GetProperty(message, "DeadLetterReason")).IsEqualTo(PropertyValue.FromString("MaxDeliveryCountExceeded"));
    }

    [Test]
    public async Task New_maximum_delivery_count_applies_to_the_next_failure()
    {
        var fixture = new EntityFixture();
        fixture.Send();
        fixture.Settle(fixture.Lock().Single(), SettlementKind.Abandon);
        fixture.Settle(fixture.Lock().Single(), SettlementKind.Abandon);

        fixture.Update(queue => queue with { MaxDeliveryCount = 1 });
        await Assert.That(fixture.Peek().Length).IsEqualTo(1);
        fixture.Settle(fixture.Lock().Single(), SettlementKind.Abandon);

        await Assert.That(fixture.Peek()).IsEmpty();
        await Assert.That(fixture.DeadLetterQueue.PeekOne().DeliveryCount).IsEqualTo(3);
    }

    // Unconfirmed: whether repeated releases lead to dead-lettering. Here they never do.
    [Test]
    public async Task Release_never_counts()
    {
        var fixture = new EntityFixture(maxDeliveryCount: 1);
        fixture.Send();

        for (var i = 0; i < 20; i++)
        {
            fixture.Settle(fixture.Lock().Single(), SettlementKind.Release);
        }

        await Assert.That(fixture.Lock().Single().DeliveryCount).IsEqualTo(0);
    }

    [Test]
    public async Task Message_in_the_subqueue_stays_there_however_often_it_is_abandoned()
    {
        var fixture = new EntityFixture(maxDeliveryCount: 1);
        fixture.Send();
        fixture.Settle(fixture.Lock().Single(), SettlementKind.Abandon);

        for (var i = 0; i < 50; i++)
        {
            var delivery = fixture.Lock(entity: fixture.DeadLetterQueue).Single();
            await Assert.That(delivery.DeliveryCount).IsEqualTo(1 + i);
            fixture.DeadLetterQueue.Settle(delivery.LockToken, new Settlement(SettlementKind.Abandon));
        }

        await Assert.That(fixture.DeadLetterQueue.PeekOne().SequenceNumber).IsEqualTo(1);
    }

    // Unconfirmed: the reply when a client dead-letters a message that is already in the subqueue.
    [Test]
    public async Task Message_in_the_subqueue_cannot_be_dead_lettered_and_stays_locked()
    {
        var fixture = new EntityFixture();
        fixture.Send();
        fixture.Settle(fixture.Lock().Single(), SettlementKind.DeadLetter);
        var delivery = fixture.Lock(entity: fixture.DeadLetterQueue).Single();

        foreach (var reason in new[] { null, "reason" })
        {
            var error = fixture.DeadLetterQueue.Settle(
                delivery.LockToken, new Settlement(SettlementKind.DeadLetter) { DeadLetterReason = reason });
            await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        }

        var unknown = fixture.DeadLetterQueue.Settle(Guid.Empty, new Settlement(SettlementKind.DeadLetter));
        await Assert.That(unknown.Code).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(fixture.Lock(entity: fixture.DeadLetterQueue)).IsEmpty();
        await Assert.That(fixture.DeadLetterQueue.Settle(delivery.LockToken, new Settlement(SettlementKind.Complete)).IsSuccess).IsTrue();
    }

    [Test]
    public async Task Clients_cannot_send_to_the_subqueue()
    {
        var fixture = new EntityFixture();
        var message = TestMessages.CreateText();

        await Assert.That(fixture.DeadLetterQueue.Enqueue(message, default).Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(fixture.DeadLetterQueue.EnqueueBatch([new(message, default)], new long[1]).Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(fixture.DeadLetterQueue.EnqueueBatch([], []).Code).IsEqualTo(BrokerErrorCode.NotAllowed);
    }

    [Test]
    public async Task Subqueue_supports_both_receive_modes_and_uses_the_lock_duration_of_its_parent()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(2);
        foreach (var delivery in fixture.Lock(max: 2))
        {
            fixture.Settle(delivery, SettlementKind.DeadLetter);
        }

        fixture.Update(queue => queue with { LockDuration = TimeSpan.FromSeconds(5) });
        var locked = fixture.Lock(entity: fixture.DeadLetterQueue).Single();
        var sink = new RecordingDeliverySink();
        fixture.DeadLetterQueue.AddConsumer(sink, new ConsumerOptions(ReceiveMode.ReceiveAndDelete)).Value!.UpdateCredit(2, drain: false);

        await Assert.That(locked.LockedUntil).IsEqualTo(fixture.Clock.GetUtcNow().AddSeconds(5));
        await Assert.That(sink.Numbers()).IsEquivalentTo([2L]);
        fixture.Clock.Advance(TimeSpan.FromSeconds(5));
        await Assert.That(sink.Numbers()).IsEquivalentTo([2L, 1L], CollectionOrdering.Matching);
    }

    [Test]
    [Arguments(SettlementKind.Abandon)]
    [Arguments(SettlementKind.DeadLetter)]
    public async Task Changed_property_is_not_visible_in_another_entity_with_the_same_message(SettlementKind kind)
    {
        var (first, second) = (new EntityFixture(), new EntityFixture());
        var message = TestMessages.CreateText();
        first.Send(message);
        second.Send(message);

        first.Settle(first.Lock().Single(), new Settlement(kind) { PropertiesToModify = Changes });

        var changed = (kind == SettlementKind.Abandon ? first.Entity : first.DeadLetterQueue).PeekOne().Message;
        await Assert.That(first.GetProperty(changed, "custom")).IsEqualTo(PropertyValue.FromInt32(5));
        await Assert.That(first.GetProperty(message, "custom")).IsNull();
        await Assert.That(second.Peek().Single().Message).IsSameReferenceAs(message);
    }

    [Test]
    [Arguments(SettlementKind.Abandon)]
    [Arguments(SettlementKind.DeadLetter)]
    public async Task Lock_that_ends_while_properties_change_is_lost_and_the_message_keeps_its_properties(SettlementKind kind)
    {
        var rewriter = new CallbackRewriter();
        var fixture = new EntityFixture(rewriter: rewriter);
        var message = TestMessages.CreateText();
        fixture.Send(message);
        var delivery = fixture.Lock().Single();
        rewriter.OnApply = () => fixture.Clock.Advance(EntityFixture.LockDuration);

        var result = fixture.Settle(delivery, new Settlement(kind) { PropertiesToModify = Changes });

        await Assert.That(result).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(rewriter.Calls).IsEqualTo(1);
        await Assert.That(fixture.Peek().Single().Message).IsSameReferenceAs(message);
        await Assert.That(fixture.Peek().Single().DeliveryCount).IsEqualTo(1);
        await Assert.That(fixture.DeadLetterQueue.Peek(0, null, new OutgoingDelivery[1]).Value).IsEqualTo(0);
    }

    [Test]
    [Arguments(SettlementKind.Abandon)]
    [Arguments(SettlementKind.DeadLetter)]
    public async Task Rewriting_holds_no_lock_and_nobody_can_receive_the_message_meanwhile(SettlementKind kind)
    {
        // The last failed delivery, so an abandon rewrites the message twice.
        var rewriter = new CallbackRewriter();
        var fixture = new EntityFixture(maxDeliveryCount: 1, rewriter);
        fixture.Send();
        var delivery = fixture.Lock().Single();
        var observed = new List<(int Received, int Stored, int DeadLettered)>();
        rewriter.OnApply = () =>
        {
            // Another thread, because the lock would let the same one in.
            var other = Task.Run(() => (
                fixture.Lock().Length, fixture.Peek().Length, fixture.DeadLetterQueue.Peek(0, null, new OutgoingDelivery[1]).Value));
            observed.Add(other.Wait(TimeSpan.FromSeconds(30)) ? other.Result : (-1, -1, -1));
        };

        fixture.Settle(delivery, new Settlement(kind) { PropertiesToModify = Changes });

        await Assert.That(observed.Count).IsEqualTo(kind == SettlementKind.Abandon ? 2 : 1);
        await Assert.That(observed.Distinct()).IsEquivalentTo([(0, 1, 0)]);
        await Assert.That(fixture.DeadLetterQueue.PeekOne().EnqueuedSequenceNumber).IsEqualTo(1);
    }

    [Test]
    [Arguments(true, true)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(false, false)]
    public async Task Exhausted_message_moves_without_a_reason_when_rewriting_fails(bool lockEnds, bool throws)
    {
        var rewriter = throws
            ? new CallbackRewriter { OnApply = () => throw new InvalidOperationException("Rewriting failed.") }
            : new CallbackRewriter { Error = new BrokerError(BrokerErrorCode.InvalidArgument) };
        var fixture = new EntityFixture(maxDeliveryCount: 1, rewriter);
        fixture.SendMany(2);
        var original = fixture.Peek()[0].Message;
        var deliveries = fixture.Lock(max: 2);

        if (lockEnds)
        {
            fixture.Clock.Advance(EntityFixture.LockDuration);
        }
        else
        {
            await Assert.That(fixture.Settle(deliveries[0], SettlementKind.Abandon)).IsEqualTo(BrokerErrorCode.None);
            await Assert.That(fixture.Settle(deliveries[1], SettlementKind.Abandon)).IsEqualTo(BrokerErrorCode.None);
        }

        await Assert.That(rewriter.Calls).IsEqualTo(2);
        await Assert.That(fixture.Peek()).IsEmpty();
        var dead = fixture.Lock(max: 3, fixture.DeadLetterQueue);
        await Assert.That(dead.Select(delivery => delivery.EnqueuedSequenceNumber)).IsEquivalentTo([1L, 2L], CollectionOrdering.Matching);
        await Assert.That(dead[0].Message).IsSameReferenceAs(original);
    }

    [Test]
    public async Task Message_stays_locked_when_its_properties_are_refused_in_a_settlement()
    {
        var fixture = new EntityFixture(rewriter: new CallbackRewriter { Error = new BrokerError(BrokerErrorCode.InvalidArgument, "too many") });
        fixture.Send();
        var delivery = fixture.Lock().Single();

        await Assert.That(fixture.Settle(delivery, new Settlement(SettlementKind.DeadLetter) { PropertiesToModify = Changes }))
            .IsEqualTo(BrokerErrorCode.InvalidArgument);

        await Assert.That(fixture.Settle(delivery, SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(fixture.Peek()).IsEmpty();
    }

    // A defect must not look like a mistake of the client, whatever the type of the exception.
    [Test]
    public async Task Message_stays_locked_when_rewriting_fails_in_a_settlement()
    {
        var rewriter = new CallbackRewriter { OnApply = () => throw new ArgumentOutOfRangeException("index") };
        var fixture = new EntityFixture(rewriter: rewriter);
        fixture.Send();
        var delivery = fixture.Lock().Single();

        await Assert.That(() => fixture.Settle(delivery, new Settlement(SettlementKind.DeadLetter) { PropertiesToModify = Changes }))
            .Throws<ArgumentOutOfRangeException>();

        await Assert.That(fixture.Settle(delivery, SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(fixture.Peek()).IsEmpty();
    }

    [Test]
    [Timeout(60_000)]
    public async Task Concurrent_failures_dead_letter_each_message_once(CancellationToken cancellation)
    {
        const int Messages = 5000;
        const int Workers = 4;
        var fixture = new EntityFixture(maxDeliveryCount: 3);
        fixture.SendMany(Messages);
        var dead = new ConcurrentBag<long>();

        // Some deliveries are abandoned, some are dead-lettered by the client, and the clock ends the locks of the others.
        var working = Enumerable.Range(0, Workers).Select(worker => Task.Run(
            () =>
            {
                for (var i = worker; dead.Count < Messages && !cancellation.IsCancellationRequested; i++)
                {
                    foreach (var delivery in fixture.Lock(max: 5))
                    {
                        if (i % 3 != 0)
                        {
                            fixture.Settle(delivery, i % 3 == 1 ? SettlementKind.Abandon : SettlementKind.DeadLetter);
                        }
                    }

                    foreach (var delivery in fixture.Lock(max: 7, fixture.DeadLetterQueue))
                    {
                        if (i % 5 != 0 && fixture.DeadLetterQueue.Settle(delivery.LockToken, new Settlement(SettlementKind.Complete)).IsSuccess)
                        {
                            dead.Add(delivery.EnqueuedSequenceNumber);
                        }
                    }

                    if (i % 10 == 0)
                    {
                        fixture.Clock.Advance(EntityFixture.LockDuration / 4);
                    }
                }
            },
            cancellation));
        await Task.WhenAll(working);

        await Assert.That(dead.Order()).IsEquivalentTo(DeliveryExtensions.Range(1, Messages), CollectionOrdering.Matching);
        await Assert.That(fixture.Entity.SizeInBytes + fixture.DeadLetterQueue.SizeInBytes).IsEqualTo(0);

        // Nothing is locked, so each timer rings once more at most.
        fixture.Clock.Advance(EntityFixture.LockDuration);
        await Assert.That(fixture.Timers.Created.Any(timer => timer.IsSet)).IsFalse();
    }

    private static PropertyChange Set(string name, PropertyValue value) => new(name, IsSystem: false, IsRemoval: false, value);
}
