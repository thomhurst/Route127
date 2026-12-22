using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

public class SessionLockTests
{
    private static readonly TimeSpan LockDuration = SessionFixture.LockDuration;

    [Test]
    public async Task Release_returns_messages_without_counting_a_failure()
    {
        var fixture = new SessionFixture();
        fixture.SendMany(3);
        var old = fixture.Accept();
        var (_, consumer) = fixture.Receive(old, credit: 2);
        consumer.Close();

        old.Release();
        old.Release();

        var (sink, _) = fixture.Receive(fixture.Accept(null), credit: 3);
        await Assert.That(string.Join(',', sink.Numbers())).IsEqualTo("1,2,3");
        await Assert.That(sink.Deliveries.All(delivery => delivery.DeliveryCount == 0)).IsTrue();
    }

    [Test]
    public async Task Release_closes_a_consumer_that_is_still_there()
    {
        var fixture = new SessionFixture();
        var held = fixture.Accept();
        var (sink, _) = fixture.Receive(held, credit: 1);

        held.Release();
        fixture.Send();

        await Assert.That(sink.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(sink.Deliveries).IsEmpty();
    }

    [Test]
    public async Task Expiry_counts_a_failure_for_each_delivered_message_and_closes_the_consumer()
    {
        var fixture = new SessionFixture();
        fixture.SendMany(3);
        var (old, _) = fixture.Receive(fixture.Accept(), credit: 2);

        fixture.Clock.Advance(LockDuration - TimeSpan.FromMilliseconds(1));
        await Assert.That(old.ClosedReasons).IsEmpty();
        fixture.Clock.Advance(TimeSpan.FromMilliseconds(1));

        await Assert.That(old.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        var (sink, _) = fixture.Receive(fixture.Accept(null), credit: 3);
        await Assert.That(string.Join(',', sink.Numbers())).IsEqualTo("1,2,3");
        await Assert.That(string.Join(',', sink.Deliveries.Select(delivery => delivery.DeliveryCount))).IsEqualTo("1,1,0");
    }

    [Test]
    public async Task Consumer_is_closed_without_a_broker_lock()
    {
        var fixture = new SessionFixture();
        fixture.Send();
        BrokerResult<ISessionLock> next = default;
        var sink = new ClosedSink(() => Task.Run(() => next = fixture.TryAccept(null)).Wait());
        BrokerFixture.Require(fixture.Entity.AddConsumer(sink, new ConsumerOptions(ReceiveMode.PeekLock, fixture.Accept())))
            .UpdateCredit(1, drain: false);

        fixture.Clock.Advance(LockDuration);

        await Assert.That(next.IsSuccess).IsTrue();
    }

    [Test]
    public async Task Exhausted_messages_are_dead_lettered_in_order_when_the_lock_ends()
    {
        var fixture = new SessionFixture(maxDeliveryCount: 2);
        fixture.SendMany(3);
        var held = fixture.Accept();
        var (sink, consumer) = fixture.Receive(held, credit: 3);

        // They are delivered again in another order than that of their numbers.
        consumer.UpdateCredit(0, drain: false);
        fixture.Settle(sink.Deliveries[1], SettlementKind.Abandon);
        consumer.UpdateCredit(1, drain: false);
        fixture.Settle(sink.Deliveries[0], SettlementKind.Abandon);
        consumer.UpdateCredit(1, drain: false);
        await Assert.That(string.Join(',', sink.Numbers())).IsEqualTo("1,2,3,2,1");

        fixture.Clock.Advance(LockDuration);

        var dead = new OutgoingDelivery[10];
        var count = BrokerFixture.Require(fixture.DeadLetterQueue.Peek(0, null, dead));
        await Assert.That(string.Join(',', dead[..count].Select(message => message.EnqueuedSequenceNumber))).IsEqualTo("1,2");
        await Assert.That(fixture.GetProperty(dead[0].Message, "DeadLetterReason"))
            .IsEqualTo(PropertyValue.FromString("MaxDeliveryCountExceeded"));
        await Assert.That(fixture.Peek().Numbers().Single()).IsEqualTo(3);
        await Assert.That(fixture.Receive(fixture.Accept(null), credit: 3).Sink.Numbers().Single()).IsEqualTo(3);
    }

    [Test]
    public async Task Renewal_uses_the_current_duration_and_has_no_limit()
    {
        var fixture = new SessionFixture();
        fixture.Send();
        var held = fixture.Accept();
        var (sink, _) = fixture.Receive(held, credit: 5);
        for (var i = 0; i < 1000; i++)
        {
            fixture.Clock.Advance(LockDuration - TimeSpan.FromSeconds(1));
            await Assert.That(fixture.Sessions.RenewLock("session", held).Value).IsEqualTo(fixture.Clock.GetUtcNow() + LockDuration);
        }

        fixture.Update(queue => queue with { LockDuration = LockDuration * 2 });
        await Assert.That(held.LockedUntil).IsEqualTo(fixture.Clock.GetUtcNow() + LockDuration);
        await Assert.That(fixture.Sessions.RenewLock("session").Value).IsEqualTo(fixture.Clock.GetUtcNow() + (LockDuration * 2));
        await Assert.That(held.LockedUntil).IsEqualTo(fixture.Clock.GetUtcNow() + (LockDuration * 2));

        fixture.Clock.Advance(LockDuration * 1.5);
        fixture.Send();
        await Assert.That(sink.Deliveries[^1].LockedUntil).IsEqualTo(held.LockedUntil);
        await Assert.That(sink.ClosedReasons).IsEmpty();
        await Assert.That(fixture.Settle(sink.Deliveries[0])).IsEqualTo(BrokerErrorCode.None);
    }

    [Test]
    public async Task Everything_fails_at_the_end_of_the_lock_even_when_the_timer_has_not_rung()
    {
        Func<SessionFixture, ISessionLock, OutgoingDelivery, BrokerErrorCode>[] operations =
        [
            (fixture, held, _) => fixture.Sessions.RenewLock("session", held).Error.Code,
            (fixture, _, _) => fixture.Sessions.RenewLock("session").Error.Code,
            (fixture, held, _) => fixture.Sessions.GetState("session", held).Error.Code,
            (fixture, held, _) => fixture.Sessions.SetState("session", null, held).Code,
            (fixture, _, delivery) => fixture.Settle(delivery),
            (fixture, _, delivery) => fixture.Settle(delivery, SettlementKind.DeadLetter),
            (fixture, _, delivery) => fixture.Entity.RenewLock(delivery.LockToken).Error.Code,
            (fixture, held, _) => fixture.Entity.AddConsumer(
                new RecordingDeliverySink(), new ConsumerOptions(ReceiveMode.PeekLock, held)).Error.Code,
            (fixture, _, _) => fixture.Entity.ReceiveBySequenceNumber([1], ReceiveMode.PeekLock, "session", new OutgoingDelivery[1]).Error.Code,
        ];

        foreach (var operation in operations)
        {
            var clock = new SilentClock();
            var fixture = new SessionFixture(clock: clock);
            fixture.Send();
            var held = fixture.Accept();
            var (sink, _) = fixture.Receive(held, credit: 5);

            clock.Now = held.LockedUntil;

            await Assert.That(operation(fixture, held, sink.Deliveries[0])).IsEqualTo(BrokerErrorCode.SessionLockLost);
            await Assert.That(sink.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
            await Assert.That(fixture.Peek().Single().DeliveryCount).IsEqualTo(1);
        }
    }

    [Test]
    [Arguments("session")]
    [Arguments(null)]
    public async Task Session_whose_lock_is_over_can_be_accepted_before_the_timer_rings(string? sessionId)
    {
        var clock = new SilentClock();
        var fixture = new SessionFixture(clock: clock);
        fixture.Send();
        var old = fixture.Accept();
        var (sink, _) = fixture.Receive(old, credit: 5);
        clock.Now = old.LockedUntil;

        // A message that arrives now is not for the old receiver.
        fixture.Send();
        await Assert.That(sink.Numbers().Single()).IsEqualTo(1);

        // Too late: the delivery counts as failed.
        old.Release();
        var next = fixture.Accept(sessionId);

        await Assert.That(string.Join(',', fixture.Receive(next, credit: 5).Sink.Deliveries.Select(item => item.DeliveryCount))).IsEqualTo("1,0");
        await Assert.That(sink.ClosedReasons.Count).IsEqualTo(1);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Old_lock_does_not_affect_the_new_holder(bool release)
    {
        var fixture = new SessionFixture();
        fixture.Send();
        var old = fixture.Accept();
        var (oldSink, _) = fixture.Receive(old, credit: 1);
        if (release)
        {
            old.Release();
        }
        else
        {
            fixture.Clock.Advance(LockDuration);
        }

        var held = fixture.Accept();
        var (sink, _) = fixture.Receive(held, credit: 1);
        BrokerFixture.Require(fixture.Sessions.SetState("session", new byte[] { 1 }, held));
        var delivery = oldSink.Deliveries.Single();
        BrokerErrorCode[] codes =
        [
            fixture.Sessions.RenewLock("session", old).Error.Code,
            fixture.Sessions.GetState("session", old).Error.Code,
            fixture.Sessions.SetState("session", null, old).Code,
            fixture.Entity.AddConsumer(new RecordingDeliverySink(), new ConsumerOptions(ReceiveMode.PeekLock, old)).Error.Code,
            .. Enum.GetValues<SettlementKind>().Where(kind => kind != SettlementKind.Defer).Select(kind => fixture.Settle(delivery, kind)),
        ];
        old.Release();

        await Assert.That(codes.Distinct().Single()).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Sessions.GetState("session", held).State!.Value.Length).IsEqualTo(1);
        await Assert.That(sink.ClosedReasons).IsEmpty();
        await Assert.That(fixture.Settle(sink.Deliveries.Single())).IsEqualTo(BrokerErrorCode.None);
    }

    [Test]
    public async Task Lock_proves_nothing_for_another_session_or_entity()
    {
        var fixture = new SessionFixture();
        var other = new SessionFixture();
        var foreign = other.Accept();
        other.Send();
        var foreignDelivery = other.Receive(foreign, credit: 1).Sink.Deliveries.Single();
        fixture.Accept();
        var second = fixture.Accept("second");

        await Assert.That(fixture.Sessions.RenewLock("session", second).Error.Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Sessions.RenewLock("session", foreign).Error.Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Entity.AddConsumer(new RecordingDeliverySink(), new ConsumerOptions(ReceiveMode.PeekLock, foreign)).Error.Code)
            .IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Settle(foreignDelivery)).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(other.Settle(foreignDelivery)).IsEqualTo(BrokerErrorCode.None);
    }

    [Test]
    public async Task Operations_after_deletion_find_no_entity_and_release_does_nothing()
    {
        var fixture = new SessionFixture();
        fixture.Send();
        var held = fixture.Accept();
        var (sink, _) = fixture.Receive(held, credit: 1);

        fixture.Entity.Delete().Finish();
        held.Release();

        await Assert.That(sink.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(fixture.Sessions.RenewLock("session", held).Error.Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(fixture.Sessions.GetState("session", held).Error.Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(fixture.Sessions.SetState("session", null, held).Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(fixture.Sessions.List(null, 0, 1).Error.Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(fixture.Settle(sink.Deliveries.Single())).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(fixture.Timers.Created.Single().IsSet).IsFalse();
        await Assert.That(fixture.Sessions.Count).IsEqualTo(0);
    }

    private sealed class ClosedSink(Action onClosed) : IDeliverySink
    {
        public bool TryDeliver(in OutgoingDelivery delivery) => true;

        public void OnDrained()
        {
        }

        public void OnClosed(BrokerError reason) => onClosed();
    }
}
