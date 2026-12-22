// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs (RoundRobinSessions,
//   DeadLetterMessages, RenewSessionLock, ReceiverThrowsAfterSessionLockLost,
//   ClientThrowsSessionCannotBeLockedWhenSessionLocked, GetAndSetSessionStateTest, SessionOrderingIsGuaranteed)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/session_receiver_test.go (TestSessionReceiver_acceptSession,
//   TestSessionReceiver_blankSessionIDs, TestSessionReceiver_roundRobin)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/test_sessions.py (test_session_message_expiry)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Text;
using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <summary>Live tests of the SDKs, as calls to the broker.</summary>
public class SdkSessionTests
{
    [Test]
    public async Task Second_accept_of_a_locked_session_is_refused_and_another_session_works()
    {
        var fixture = new SessionFixture();
        fixture.Accept("sessionId");

        fixture.Accept("sessionId2");

        await Assert.That(fixture.TryAccept("sessionId").Error.Code).IsEqualTo(BrokerErrorCode.SessionCannotBeLocked);
    }

    [Test]
    public async Task Accepting_peeking_and_releasing_goes_round_the_sessions()
    {
        var fixture = new SessionFixture();
        string[] sessions = ["1", "2", "3"];
        foreach (var session in sessions)
        {
            fixture.SendMany(10, session);
        }

        for (var i = 0; i < 10; i++)
        {
            var held = fixture.Accept(null);
            var peeked = fixture.Peek(held.SessionId, from: 1, max: 10);

            var first = (int.Parse(held.SessionId) * 10) - 9;
            await Assert.That(peeked.Numbers().SequenceEqual(DeliveryExtensions.Range(first, first + 9))).IsTrue();
            held.Release();
        }
    }

    [Test]
    public async Task Next_session_gives_each_session_until_none_is_left()
    {
        var fixture = new SessionFixture();
        for (var i = 0; i < 5; i++)
        {
            fixture.Send($"session{i}");
        }

        var received = new HashSet<string>();
        while (fixture.TryAccept(null) is { IsSuccess: true, Value: var held })
        {
            var (sink, _) = fixture.Receive(held, credit: 1);
            await Assert.That(fixture.Settle(sink.Deliveries.Single(), sessionId: held.SessionId)).IsEqualTo(BrokerErrorCode.None);
            received.Add(held.SessionId);
            held.Release();
        }

        await Assert.That(received.Count).IsEqualTo(5);
    }

    [Test]
    public async Task Empty_session_id_works()
    {
        var fixture = new SessionFixture();
        fixture.SendMany(2, "");

        var held = fixture.Accept("");
        var (sink, _) = fixture.Receive(held, credit: 2);

        await Assert.That(held.SessionId).IsEqualTo("");
        await Assert.That(sink.Deliveries.Select(delivery => fixture.Settle(delivery, sessionId: "")).All(code => code == BrokerErrorCode.None)).IsTrue();
        await Assert.That(fixture.Peek()).IsEmpty();
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Order_is_guaranteed_under_a_session_lock(bool prefetch)
    {
        var fixture = new SessionFixture();
        var (sink, consumer) = fixture.Receive(fixture.Accept(), credit: prefetch ? 5u : 0);

        for (var number = 1; number <= 100; number++)
        {
            fixture.Send();
            consumer.UpdateCredit(prefetch ? 5u : 1, drain: false);

            var delivery = sink.Deliveries[^1];
            await Assert.That(delivery.SequenceNumber).IsEqualTo(number);
            await Assert.That(fixture.Settle(delivery)).IsEqualTo(BrokerErrorCode.None);
        }
    }

    [Test]
    [Arguments("sessionId1")]
    [Arguments(null)]
    public async Task Renewal_gives_a_later_time(string? sessionId)
    {
        var fixture = new SessionFixture();
        fixture.Send("sessionId2");
        fixture.Send("sessionId1");
        var held = fixture.Accept(sessionId);
        var delivery = fixture.Receive(held, credit: 1).Sink.Deliveries.Single();
        var before = held.LockedUntil;

        fixture.Clock.Advance(TimeSpan.FromSeconds(10));
        BrokerFixture.Require(fixture.Sessions.RenewLock(held.SessionId, held));

        await Assert.That(held.LockedUntil).IsGreaterThan(before);
        await Assert.That(fixture.Settle(delivery, sessionId: held.SessionId)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(fixture.Peek(held.SessionId)).IsEmpty();
    }

    [Test]
    [Arguments("sessionId1")]
    [Arguments(null)]
    public async Task Receiver_is_closed_and_everything_fails_after_the_lock_is_lost(string? sessionId)
    {
        var fixture = new SessionFixture();
        fixture.SendMany(3, "sessionId1");
        fixture.SendMany(3, "sessionId2");
        var held = fixture.Accept(sessionId);
        var (sink, _) = fixture.Receive(held, credit: 1);

        fixture.Clock.Advance(SessionFixture.LockDuration + TimeSpan.FromSeconds(5));

        var delivery = sink.Deliveries.Single();
        await Assert.That(sink.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Sessions.SetState(held.SessionId, null, held).Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Sessions.GetState(held.SessionId, held).Error.Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Settle(delivery, SettlementKind.Complete, held.SessionId)).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Settle(delivery, SettlementKind.Complete, held.SessionId)).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Settle(delivery, SettlementKind.DeadLetter, held.SessionId)).IsEqualTo(BrokerErrorCode.SessionLockLost);
    }

    [Test]
    public async Task Delivery_count_is_above_zero_after_the_lock_ended()
    {
        var fixture = new SessionFixture();
        fixture.Send();
        var old = fixture.Accept();
        var delivery = fixture.Receive(old, credit: 1).Sink.Deliveries.Single();

        fixture.Clock.Advance(TimeSpan.FromMinutes(2));
        await Assert.That(fixture.Settle(delivery)).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Sessions.RenewLock("session", old).Error.Code).IsEqualTo(BrokerErrorCode.SessionLockLost);

        var again = fixture.Receive(fixture.Accept(), credit: 1).Sink.Deliveries.Single();
        await Assert.That(again.DeliveryCount).IsGreaterThan(0);
        await Assert.That(fixture.Settle(again)).IsEqualTo(BrokerErrorCode.None);
    }

    [Test]
    [Arguments("session")]
    [Arguments(null)]
    public async Task State_is_set_read_kept_for_the_next_receiver_and_cleared(string? sessionId)
    {
        var fixture = new SessionFixture();
        fixture.Send();
        var held = fixture.Accept(sessionId);
        var delivery = fixture.Receive(held, credit: 1).Sink.Deliveries.Single();
        await Assert.That(fixture.Sessions.GetState("session", held).State).IsNull();

        SetState("Received Message From Session!");
        await Assert.That(GetState()).IsEqualTo("Received Message From Session!");
        await Assert.That(fixture.Settle(delivery)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(fixture.Peek("session")).IsEmpty();
        SetState("Completed Message On Session!");
        held.Release();
        held = fixture.Accept();
        await Assert.That(GetState()).IsEqualTo("Completed Message On Session!");

        BrokerFixture.Require(fixture.Sessions.SetState("session", null, held));
        await Assert.That(fixture.Sessions.GetState("session", held).State).IsNull();

        void SetState(string text) => BrokerFixture.Require(fixture.Sessions.SetState("session", Encoding.UTF8.GetBytes(text), held));

        string GetState() => Encoding.UTF8.GetString(fixture.Sessions.GetState("session", held).State!.Value.Span);
    }

    [Test]
    [Arguments("sessionId1")]
    [Arguments(null)]
    public async Task Dead_lettered_session_messages_are_read_without_a_session(string? sessionId)
    {
        var fixture = new SessionFixture();
        fixture.SendMany(10, "sessionId1");
        var (sink, _) = fixture.Receive(fixture.Accept(sessionId), credit: 10);
        foreach (var delivery in sink.Deliveries)
        {
            BrokerFixture.Require(fixture.Entity.Settle(delivery.LockToken, new Settlement(SettlementKind.DeadLetter)
            {
                SessionId = "sessionId1",
                DeadLetterReason = "testReason",
                DeadLetterDescription = "testDescription",
            }));
        }

        await Assert.That(fixture.Peek("sessionId1")).IsEmpty();
        await Assert.That(fixture.DeadLetterQueue.Sessions).IsNull();
        var (dead, _) = BrokerFixture.Receive(fixture.DeadLetterQueue, credit: 10, ReceiveMode.PeekLock);
        await Assert.That(dead.Deliveries.Select(delivery => delivery.EnqueuedSequenceNumber).SequenceEqual(DeliveryExtensions.Range(1, 10))).IsTrue();
        foreach (var delivery in dead.Deliveries)
        {
            await Assert.That(fixture.GetProperty(delivery.Message, "DeadLetterReason")).IsEqualTo(PropertyValue.FromString("testReason"));
            await Assert.That(fixture.GetProperty(delivery.Message, "DeadLetterErrorDescription"))
                .IsEqualTo(PropertyValue.FromString("testDescription"));
            BrokerFixture.Require(fixture.DeadLetterQueue.Settle(delivery.LockToken, new Settlement(SettlementKind.Complete)));
        }
    }
}
