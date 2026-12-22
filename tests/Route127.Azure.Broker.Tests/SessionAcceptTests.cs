using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

public class SessionAcceptTests
{
    private static readonly TimeSpan LockDuration = SessionFixture.LockDuration;

    [Test]
    public async Task Named_session_needs_no_messages_and_gets_the_lock_duration()
    {
        var fixture = new SessionFixture();

        var accepted = fixture.Accept("new");

        await Assert.That(accepted.SessionId).IsEqualTo("new");
        await Assert.That(accepted.LockedUntil).IsEqualTo(fixture.Clock.GetUtcNow() + LockDuration);
    }

    [Test]
    public async Task Locked_session_is_refused_at_once_even_with_a_timeout()
    {
        var fixture = new SessionFixture();
        fixture.Accept();

        var second = fixture.Sessions.AcceptAsync("session", SessionFixture.Wait, CancellationToken.None);

        await Assert.That(second.IsCompleted).IsTrue();
        await Assert.That((await second).Error.Code).IsEqualTo(BrokerErrorCode.SessionCannotBeLocked);
        await Assert.That(fixture.ConnectionTimers.Created).IsEmpty();
    }

    [Test]
    [Arguments(128, BrokerErrorCode.None)]
    [Arguments(129, BrokerErrorCode.InvalidArgument)]
    public async Task Session_id_has_at_most_128_characters(int length, BrokerErrorCode expected)
    {
        var fixture = new SessionFixture();
        var id = new string('x', length);

        await Assert.That(fixture.TryAccept(id).Error.Code).IsEqualTo(expected);
        await Assert.That(fixture.Entity.Enqueue(TestMessages.CreateText(), new SendOptions { SessionId = id }).Error.Code).IsEqualTo(expected);
    }

    // Unconfirmed: whether ids that differ only in case are different sessions.
    [Test]
    public async Task Empty_id_and_ids_that_differ_in_case_are_sessions_of_their_own()
    {
        var fixture = new SessionFixture();
        fixture.Send("");

        await Assert.That(fixture.Accept(null).SessionId).IsEqualTo("");
        await Assert.That(fixture.TryAccept("").Error.Code).IsEqualTo(BrokerErrorCode.SessionCannotBeLocked);
        await Assert.That(fixture.TryAccept("a").IsSuccess).IsTrue();
        await Assert.That(fixture.TryAccept("A").IsSuccess).IsTrue();
    }

    // Unconfirmed: the order in which available sessions are handed out.
    [Test]
    public async Task Next_session_is_the_one_that_has_been_available_longest()
    {
        var fixture = new SessionFixture();
        foreach (var id in new[] { "c", "a", "b", "c" })
        {
            fixture.Send(id);
        }

        var first = fixture.Accept(null);
        var second = fixture.Accept(null);
        first.Release();
        var rest = new[] { fixture.Accept(null).SessionId, fixture.Accept(null).SessionId };

        await Assert.That((first.SessionId, second.SessionId)).IsEqualTo(("c", "a"));
        await Assert.That(string.Join(',', rest)).IsEqualTo("b,c");
        await Assert.That(fixture.TryAccept(null).Error.Code).IsEqualTo(BrokerErrorCode.Timeout);
    }

    [Test]
    public async Task Named_accept_takes_a_session_from_the_middle_of_the_available_ones()
    {
        var fixture = new SessionFixture();
        fixture.Send("a");
        fixture.Send("b");
        fixture.Send("c");

        fixture.Accept("b");

        await Assert.That(fixture.Accept(null).SessionId).IsEqualTo("a");
        await Assert.That(fixture.Accept(null).SessionId).IsEqualTo("c");
    }

    // Unconfirmed: whether a session with state but no active messages is offered.
    [Test]
    public async Task Session_with_only_state_or_only_delivered_messages_is_not_available()
    {
        var fixture = new SessionFixture();
        var state = fixture.Accept("state");
        BrokerFixture.Require(fixture.Sessions.SetState("state", new byte[1], state));
        state.Release();
        fixture.Send("taken");
        fixture.Receive(fixture.Accept("taken"), credit: 1);

        await Assert.That(fixture.TryAccept(null).Error.Code).IsEqualTo(BrokerErrorCode.Timeout);
        await Assert.That(fixture.TryAccept("state").IsSuccess).IsTrue();
    }

    [Test]
    public async Task Waiting_callers_are_served_in_order()
    {
        var fixture = new SessionFixture();
        var first = fixture.StartAccept();
        var second = fixture.StartAccept();
        var third = fixture.StartAccept();
        await Assert.That(first.IsCompleted || second.IsCompleted || third.IsCompleted).IsFalse();

        fixture.Send("a");
        fixture.Send("a");
        fixture.Send("b");

        await Assert.That((await first).Value!.SessionId).IsEqualTo("a");
        await Assert.That((await second).Value!.SessionId).IsEqualTo("b");
        await Assert.That(third.IsCompleted).IsFalse();
        await Assert.That(fixture.TryAccept("a").Error.Code).IsEqualTo(BrokerErrorCode.SessionCannotBeLocked);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Waiting_caller_gets_a_session_that_is_released_or_whose_lock_ends(bool release)
    {
        var fixture = new SessionFixture();
        fixture.SendMany(2);
        var old = fixture.Accept();
        fixture.Receive(old, credit: 2);
        var waiting = fixture.StartAccept();

        if (release)
        {
            old.Release();
        }
        else
        {
            fixture.Clock.Advance(LockDuration);
        }

        var accepted = (await waiting).Value!;
        await Assert.That(accepted.LockedUntil).IsEqualTo(fixture.Clock.GetUtcNow() + LockDuration);
        await Assert.That(string.Join(',', fixture.Receive(accepted, credit: 2).Sink.Numbers())).IsEqualTo("1,2");
    }

    [Test]
    public async Task Wait_ends_with_a_timeout_on_the_connection_clock_only()
    {
        var fixture = new SessionFixture();
        var held = fixture.Accept("held");
        var waiting = fixture.StartAccept();

        fixture.Clock.Advance(TimeSpan.FromHours(1));
        await Assert.That(waiting.IsCompleted).IsFalse();
        await Assert.That(fixture.Sessions.RenewLock("held", held).Error.Code).IsEqualTo(BrokerErrorCode.SessionLockLost);

        held = fixture.Accept("held");
        fixture.ConnectionClock.Advance(TimeSpan.FromHours(1));
        await Assert.That((await waiting).Error.Code).IsEqualTo(BrokerErrorCode.Timeout);
        await Assert.That(fixture.Sessions.RenewLock("held", held).IsSuccess).IsTrue();

        // Nobody waits any more, so the session stays available.
        fixture.Send("late");
        await Assert.That(fixture.Accept(null).SessionId).IsEqualTo("late");
    }

    [Test]
    public async Task Longest_possible_timeout_is_accepted()
    {
        var fixture = new SessionFixture();

        var waiting = fixture.Sessions.AcceptAsync(null, TimeSpan.MaxValue, CancellationToken.None).AsTask();
        fixture.Send();

        await Assert.That((await waiting).IsSuccess).IsTrue();
    }

    [Test]
    public async Task Infinite_timeout_waits_until_there_is_a_session()
    {
        var fixture = new SessionFixture();

        var waiting = fixture.Sessions.AcceptAsync(null, Timeout.InfiniteTimeSpan, CancellationToken.None).AsTask();
        fixture.ConnectionClock.Advance(TimeSpan.FromDays(100));
        await Assert.That(waiting.IsCompleted).IsFalse();
        fixture.Send();

        await Assert.That((await waiting).IsSuccess).IsTrue();
    }

    [Test]
    [Arguments(null)]
    [Arguments("session")]
    public async Task Other_negative_timeouts_are_errors_of_the_caller(string? sessionId)
    {
        var fixture = new SessionFixture();

        await Assert.That(async () => await fixture.Sessions.AcceptAsync(sessionId, TimeSpan.FromSeconds(-1), CancellationToken.None))
            .Throws<ArgumentOutOfRangeException>();
        await Assert.That(fixture.Sessions.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Cancelled_caller_gets_no_session()
    {
        var fixture = new SessionFixture();
        using var source = new CancellationTokenSource();
        var cancelled = fixture.StartAccept(source.Token);
        var next = fixture.StartAccept();

        await source.CancelAsync();
        fixture.Send();

        await Assert.That(async () => await cancelled).Throws<OperationCanceledException>();
        await Assert.That((await next).Value!.SessionId).IsEqualTo("session");
        next.Result.Value!.Release();
        await Assert.That(async () => await fixture.StartAccept(source.Token)).Throws<OperationCanceledException>();
        await Assert.That(fixture.TryAccept(null).IsSuccess).IsTrue();
    }

    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas: 5,000 concurrent receive requests on an
    // entity, and "Subsequent receive requests are rejected with a server busy error".
    [Test]
    public async Task Number_of_waiting_callers_is_limited_and_every_end_of_a_wait_makes_room()
    {
        var fixture = new SessionFixture();
        using var source = new CancellationTokenSource();
        var cancelled = fixture.StartAccept(source.Token);
        var served = fixture.StartAccept();
        for (var i = 2; i < SessionManager.MaxWaiters; i++)
        {
            _ = fixture.StartAccept();
        }

        await AssertFull();
        await Assert.That(fixture.TryAccept("named").IsSuccess).IsTrue();
        await Assert.That(fixture.TryAccept(null).Error.Code).IsEqualTo(BrokerErrorCode.Timeout);

        await source.CancelAsync();
        await Assert.That(async () => await cancelled).Throws<OperationCanceledException>();
        await AssertRoomForOne();

        fixture.Send();
        await Assert.That((await served).IsSuccess).IsTrue();
        await AssertRoomForOne();

        fixture.ConnectionClock.Advance(SessionFixture.Wait);
        await AssertRoomForAll();

        fixture.Update(queue => queue with { Status = "ReceiveDisabled" });
        fixture.Update(queue => queue with { Status = "Active" });
        await AssertRoomForAll();

        async Task AssertFull()
        {
            var timers = fixture.ConnectionTimers.Created.Count;
            var refused = fixture.StartAccept();
            await Assert.That(refused.IsCompleted).IsTrue();
            await Assert.That((await refused).Error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);
            await Assert.That(fixture.ConnectionTimers.Created.Count).IsEqualTo(timers);
        }

        async Task AssertRoomForOne()
        {
            await Assert.That(fixture.StartAccept().IsCompleted).IsFalse();
            await AssertFull();
        }

        async Task AssertRoomForAll()
        {
            for (var i = 0; i < SessionManager.MaxWaiters; i++)
            {
                if (fixture.StartAccept().IsCompleted)
                {
                    Assert.Fail($"Only {i} callers could wait.");
                }
            }

            await AssertFull();
        }
    }

    // The limit is our own: see docs/compatibility.md.
    [Test]
    public async Task Number_of_locked_sessions_is_limited_and_every_end_of_a_lock_makes_room()
    {
        var clock = new SilentClock();
        var fixture = new SessionFixture(clock: clock);
        var first = fixture.Accept("0");
        for (var i = 1; i < SessionManager.MaxLocks - 1; i++)
        {
            fixture.Accept($"{i}");
        }

        // The caller that waits takes the last place, and keeps it when it gets a session.
        var waiting = fixture.StartAccept();
        await AssertFull();
        fixture.Send("waited for");
        await Assert.That((await waiting).IsSuccess).IsTrue();
        await AssertFull();

        // Refused calls leave no session behind, and the other refusals stay as they are.
        await Assert.That(fixture.Sessions.Count).IsEqualTo(SessionManager.MaxLocks);
        await Assert.That(fixture.TryAccept("0").Error.Code).IsEqualTo(BrokerErrorCode.SessionCannotBeLocked);
        await Assert.That(fixture.TryAccept(null).Error.Code).IsEqualTo(BrokerErrorCode.Timeout);

        fixture.Send("available");
        await Assert.That(fixture.TryAccept(null).Error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        first.Release();
        await Assert.That(fixture.Accept(null).SessionId).IsEqualTo("available");
        await AssertFull();

        // The timer never rings here, so the next call has to end the locks that are over.
        clock.Now += LockDuration;
        await Assert.That(fixture.TryAccept("new").IsSuccess).IsTrue();

        async Task AssertFull()
        {
            await Assert.That(fixture.TryAccept("one more").Error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);
            var refused = fixture.StartAccept();
            await Assert.That(refused.IsCompleted).IsTrue();
            await Assert.That((await refused).Error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        }
    }

    [Test]
    public async Task Deletion_and_disabling_end_every_wait()
    {
        var fixture = new SessionFixture();
        var disabled = new[] { fixture.StartAccept(), fixture.StartAccept() };
        fixture.Update(queue => queue with { Status = "ReceiveDisabled" });
        var refused = fixture.TryAccept();
        fixture.Update(queue => queue with { Status = "Active" });
        var deleted = fixture.StartAccept();
        fixture.Entity.Delete().Finish();

        foreach (var wait in disabled)
        {
            await Assert.That((await wait).Error.Code).IsEqualTo(BrokerErrorCode.EntityDisabled);
        }

        await Assert.That(refused.Error.Code).IsEqualTo(BrokerErrorCode.EntityDisabled);
        await Assert.That((await deleted).Error.Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(fixture.TryAccept().Error.Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
    }

    [Test]
    public async Task No_timer_is_set_when_nothing_is_locked_and_nobody_waits()
    {
        var fixture = new SessionFixture();
        fixture.Send();
        await Assert.That(fixture.Timers.Created).IsEmpty();

        fixture.Accept().Release();
        await Assert.That(fixture.Timers.Created.Single().IsSet).IsFalse();

        fixture.Accept();
        await Assert.That(fixture.Timers.Created.Single().IsSet).IsTrue();
        fixture.Clock.Advance(LockDuration);
        await Assert.That(fixture.Timers.Created.Single().IsSet).IsFalse();

        var waiting = fixture.StartAccept();
        await Assert.That((await waiting).IsSuccess).IsTrue();
        await Assert.That(fixture.ConnectionTimers.Created).IsEmpty();
    }
}
