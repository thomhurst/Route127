using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <summary>Deferred messages in a queue that requires sessions.</summary>
public class SessionDeferralTests
{
    [Test]
    public async Task Session_with_only_deferred_messages_is_listed_but_not_offered()
    {
        var fixture = new SessionFixture();
        Defer(fixture, count: 2).Release();

        await Assert.That(fixture.TryAccept(null).Error.Code).IsEqualTo(BrokerErrorCode.Timeout);
        await Assert.That(fixture.List().Single()).IsEqualTo("session");

        // A new message makes it available, and is the only one that is delivered.
        fixture.Send();
        await Assert.That(fixture.Receive(fixture.Accept(null), credit: 5).Sink.Numbers().Single()).IsEqualTo(3);
    }

    [Test]
    public async Task Fetching_needs_the_lock_of_the_session_of_the_message()
    {
        var fixture = new SessionFixture();
        Defer(fixture, count: 1).Release();
        fixture.Accept("other");

        await Assert.That(TryFetch(fixture, "session", 1)).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(TryFetch(fixture, null, 1)).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(TryFetch(fixture, "other", 1)).IsEqualTo(BrokerErrorCode.MessageNotFound);
        fixture.Accept();
        await Assert.That(TryFetch(fixture, "session")).IsEqualTo(BrokerErrorCode.InvalidArgument);
        await Assert.That(TryFetch(fixture, "session", 1, 2)).IsEqualTo(BrokerErrorCode.MessageNotFound);
        await Assert.That(TryFetch(fixture, "session", 1)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(TryFetch(fixture, "session", 1)).IsEqualTo(BrokerErrorCode.MessageNotFound);
    }

    [Test]
    [Arguments(SettlementKind.Complete, "")]
    [Arguments(SettlementKind.DeadLetter, "")]
    [Arguments(SettlementKind.Abandon, "2")]
    [Arguments(SettlementKind.Defer, "2")]
    [Arguments(SettlementKind.Release, "1")]
    public async Task Settling_a_fetched_message_removes_it_or_defers_it_again(SettlementKind kind, string expectedCount)
    {
        var fixture = new SessionFixture();
        var held = Defer(fixture, count: 1);
        var (waiting, _) = fixture.Receive(held, credit: 5);
        var fetched = Fetch(fixture, 1).Single();

        await Assert.That(fetched.LockedUntil).IsEqualTo(held.LockedUntil);
        await Assert.That(fixture.Settle(fetched, kind)).IsEqualTo(BrokerErrorCode.None);

        await Assert.That(waiting.Deliveries).IsEmpty();
        await Assert.That(string.Join(',', fixture.Peek().Select(item => item.DeliveryCount))).IsEqualTo(expectedCount);
        await Assert.That(fixture.Settle(fetched, kind)).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(TryFetch(fixture, "session", 1))
            .IsEqualTo(expectedCount.Length > 0 ? BrokerErrorCode.None : BrokerErrorCode.MessageNotFound);
    }

    [Test]
    [Arguments(false, 2)]
    [Arguments(true, 1)]
    public async Task Fetched_messages_are_deferred_again_when_the_session_lock_ends(bool release, int expectedCount)
    {
        var fixture = new SessionFixture();
        var held = Defer(fixture, count: 3);
        var fetched = Fetch(fixture, 3, 1);
        if (release)
        {
            held.Release();
        }
        else
        {
            fixture.Clock.Advance(SessionFixture.LockDuration);
        }

        await Assert.That(fixture.Settle(fetched[0])).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.TryAccept(null).Error.Code).IsEqualTo(BrokerErrorCode.Timeout);
        var (sink, _) = fixture.Receive(fixture.Accept(), credit: 5);
        await Assert.That(sink.Deliveries).IsEmpty();
        await Assert.That(string.Join(',', Fetch(fixture, 1, 2, 3).Select(item => item.DeliveryCount)))
            .IsEqualTo($"{expectedCount},1,{expectedCount}");
    }

    [Test]
    public async Task Fetched_and_removed_messages_leave_no_session_behind()
    {
        var fixture = new SessionFixture();
        var held = Defer(fixture, count: 3);
        var destination = new OutgoingDelivery[3];

        var result = fixture.Entity.ReceiveBySequenceNumber([2, 3, 1], ReceiveMode.ReceiveAndDelete, "session", destination);
        held.Release();

        await Assert.That(result.Value).IsEqualTo(3);
        await Assert.That(string.Join(',', destination.Numbers())).IsEqualTo("2,3,1");
        await Assert.That(destination.All(item => item.LockToken == Guid.Empty)).IsTrue();
        await Assert.That(fixture.Sessions.Count).IsEqualTo(0);
    }

    [Test]
    [Arguments(ReceiveMode.PeekLock)]
    [Arguments(ReceiveMode.ReceiveAndDelete)]
    public async Task Session_lock_that_ends_while_other_locks_are_handled_is_lost(ReceiveMode mode)
    {
        // A full group of locks ends before the timer rings. Dead-lettering their messages then takes until the last lock ends.
        const int GroupSize = 64;
        var clock = new SilentClock();
        var rewriter = new CallbackRewriter();
        var fixture = new SessionFixture(maxDeliveryCount: 1, clock, rewriter);
        Defer(fixture, count: 1).Release();
        for (var i = 0; i < GroupSize; i++)
        {
            fixture.Send($"other-{i}");
            fixture.Receive(fixture.Accept($"other-{i}"), credit: 1);
        }

        clock.Now += SessionFixture.LockDuration / 2;
        var held = fixture.Accept();
        clock.Now += SessionFixture.LockDuration / 2;
        rewriter.OnApply = () => clock.Now = held.LockedUntil;

        var result = fixture.Entity.ReceiveBySequenceNumber([1], mode, "session", new OutgoingDelivery[1]);

        await Assert.That(rewriter.Calls).IsEqualTo(GroupSize);
        await Assert.That(result.Error.Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Peek("session").Single().State).IsEqualTo(MessageState.Deferred);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Ending_a_session_lock_returns_normal_and_fetched_messages_to_their_own_state(bool release)
    {
        var fixture = new SessionFixture();
        var held = Defer(fixture, count: 3);
        fixture.SendMany(2);
        fixture.Receive(held, credit: 2);
        Fetch(fixture, 3, 1, 2);
        if (release)
        {
            held.Release();
        }
        else
        {
            fixture.Clock.Advance(SessionFixture.LockDuration);
        }

        await Assert.That(string.Join(',', fixture.Receive(fixture.Accept(), credit: 5).Sink.Numbers())).IsEqualTo("4,5");
        await Assert.That(string.Join(',', Fetch(fixture, 1, 2, 3).Numbers())).IsEqualTo("1,2,3");
    }

    /// <summary>Sends messages to an empty queue, defers them, and returns the lock of their session.</summary>
    private static ISessionLock Defer(SessionFixture fixture, int count)
    {
        fixture.SendMany(count);
        var held = fixture.Accept();
        var (sink, consumer) = fixture.Receive(held, (uint)count);
        consumer.Close();
        foreach (var delivery in sink.Deliveries)
        {
            fixture.Settle(delivery, SettlementKind.Defer);
        }

        return held;
    }

    private static OutgoingDelivery[] Fetch(SessionFixture fixture, params long[] numbers)
    {
        var destination = new OutgoingDelivery[numbers.Length];
        BrokerFixture.Require(fixture.Entity.ReceiveBySequenceNumber(numbers, ReceiveMode.PeekLock, "session", destination));

        return destination;
    }

    private static BrokerErrorCode TryFetch(SessionFixture fixture, string? sessionId, params long[] numbers) =>
        fixture.Entity.ReceiveBySequenceNumber(numbers, ReceiveMode.PeekLock, sessionId, new OutgoingDelivery[numbers.Length]).Error.Code;
}
