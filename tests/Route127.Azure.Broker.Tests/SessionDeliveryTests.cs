using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

public class SessionDeliveryTests
{
    [Test]
    public async Task Message_without_a_session_id_is_refused_with_its_whole_batch()
    {
        var fixture = new SessionFixture();
        var message = TestMessages.CreateText();
        var scheduled = new SendOptions { ScheduledEnqueueTime = fixture.Clock.GetUtcNow().AddHours(1) };

        await Assert.That(fixture.Entity.Enqueue(message, default).Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(fixture.Entity.Enqueue(message, scheduled).Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(fixture.Entity.EnqueueBatch([new(message, new SendOptions { SessionId = "a" }), new(message, default)], new long[2]).Code)
            .IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(fixture.Peek()).IsEmpty();
        await Assert.That(fixture.Sessions.Count).IsEqualTo(0);
        await Assert.That(fixture.Send("")).IsEqualTo(1);
    }

    [Test]
    public async Task Session_id_is_only_data_for_an_entity_without_sessions()
    {
        var fixture = new EntityFixture();

        var sent = fixture.Entity.Enqueue(TestMessages.CreateText(), new SendOptions { SessionId = new string('x', 200) });

        await Assert.That(sent.Error.IsSuccess).IsTrue();
        await Assert.That(fixture.Entity.Sessions).IsNull();
        await Assert.That(fixture.Lock().Numbers().Single()).IsEqualTo(1);
    }

    // Unconfirmed: that such a copy is dead-lettered.
    [Test]
    public async Task Copy_from_a_topic_without_a_session_id_is_dead_lettered()
    {
        var fixture = new SessionFixture();
        var message = TestMessages.CreateText();

        var copied = fixture.Entity.EnqueueCopy(message, default);
        var normal = fixture.Entity.EnqueueCopy(message, new SendOptions { SessionId = "a" });

        await Assert.That((copied.Error.IsSuccess, normal.Error.IsSuccess)).IsEqualTo((true, true));
        await Assert.That(fixture.Peek().Numbers().Single()).IsEqualTo(normal.SequenceNumber);
        var dead = fixture.DeadLetterQueue.PeekOne();
        await Assert.That(fixture.GetProperty(dead.Message, "DeadLetterReason")).IsEqualTo(PropertyValue.FromString("Session ID is null"));
        await Assert.That(fixture.GetProperty(dead.Message, "DeadLetterErrorDescription")).IsEqualTo(
            PropertyValue.FromString("Session enabled entity doesn't allow a message whose session identifier is null."));

        fixture.Entity.Delete().Finish();
        await Assert.That(fixture.Entity.EnqueueCopy(message, default).Error.Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
    }

    [Test]
    public async Task Copy_without_a_session_id_is_an_ordinary_message_for_an_entity_without_sessions()
    {
        var fixture = new EntityFixture();

        await Assert.That(fixture.Entity.EnqueueCopy(TestMessages.CreateText(), default).Error.IsSuccess).IsTrue();
        await Assert.That(fixture.Lock().Length).IsEqualTo(1);
    }

    [Test]
    public async Task Consumer_needs_a_session_and_a_session_has_one_consumer_at_a_time()
    {
        var fixture = new SessionFixture();
        fixture.Send();
        var held = fixture.Accept();
        var (_, first) = fixture.Receive(held, credit: 0);

        var without = fixture.Entity.AddConsumer(new RecordingDeliverySink(), new ConsumerOptions(ReceiveMode.PeekLock));
        var second = fixture.Entity.AddConsumer(new RecordingDeliverySink(), new ConsumerOptions(ReceiveMode.PeekLock, held));
        first.Close();

        await Assert.That(without.Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(second.Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(fixture.Receive(held, credit: 1).Sink.Numbers().Single()).IsEqualTo(1);
    }

    [Test]
    public async Task Consumer_gets_only_its_session_in_order_up_to_its_credit()
    {
        var fixture = new SessionFixture();
        fixture.Send("a");
        fixture.Send("b");
        fixture.Send("a");
        fixture.Send("a");
        var (a, consumer) = fixture.Receive(fixture.Accept("a"), credit: 2);
        var (b, _) = fixture.Receive(fixture.Accept("b"), credit: 5);

        await Assert.That(string.Join(',', a.Numbers())).IsEqualTo("1,3");
        consumer.UpdateCredit(2, drain: false);
        fixture.Send("b");
        fixture.Send("a");
        fixture.Send("a");

        await Assert.That(string.Join(',', a.Numbers())).IsEqualTo("1,3,4,6");
        await Assert.That(string.Join(',', b.Numbers())).IsEqualTo("2,5");
    }

    [Test]
    public async Task Batch_over_several_sessions_reaches_each_consumer()
    {
        var fixture = new SessionFixture();
        var (a, _) = fixture.Receive(fixture.Accept("a"), credit: 5);
        var (b, _) = fixture.Receive(fixture.Accept("b"), credit: 5);
        var waiting = fixture.StartAccept();
        var items = new[] { "a", "b", "c", "a", "c" }
            .Select(id => new EnqueueItem(TestMessages.CreateText(), new SendOptions { SessionId = id })).ToArray();

        BrokerFixture.Require(fixture.Entity.EnqueueBatch(items, new long[5]));

        await Assert.That(string.Join(',', a.Numbers())).IsEqualTo("1,4");
        await Assert.That(string.Join(',', b.Numbers())).IsEqualTo("2");
        await Assert.That(string.Join(',', fixture.Receive((await waiting).Value!, credit: 5).Sink.Numbers())).IsEqualTo("3,5");
    }

    [Test]
    public async Task Drain_ends_when_the_session_is_empty_although_others_have_messages()
    {
        var fixture = new SessionFixture();
        fixture.Send("a");
        fixture.Send("b");
        var (sink, consumer) = fixture.Receive(fixture.Accept("a"), credit: 0);

        consumer.UpdateCredit(10, drain: true);
        fixture.Send("a");

        await Assert.That(sink.DrainedCalls).IsEqualTo(1);
        await Assert.That(sink.Numbers().Single()).IsEqualTo(1);
    }

    [Test]
    public async Task Blocked_sink_continues_with_the_same_message()
    {
        var fixture = new SessionFixture();
        fixture.SendMany(2);
        var held = fixture.Accept();
        var sink = new RecordingDeliverySink { Capacity = 0 };
        var consumer = BrokerFixture.Require(fixture.Entity.AddConsumer(sink, new ConsumerOptions(ReceiveMode.PeekLock, held)));
        consumer.UpdateCredit(5, drain: false);
        fixture.Send();
        await Assert.That(sink.Refusals).IsEqualTo(1);

        sink.Capacity = 10;
        consumer.NotifyWritable();

        await Assert.That(string.Join(',', sink.Numbers())).IsEqualTo("1,2,3");
    }

    [Test]
    [Arguments(SettlementKind.Abandon, 1)]
    [Arguments(SettlementKind.Release, 0)]
    public async Task Returned_message_comes_before_later_ones(SettlementKind kind, int expectedCount)
    {
        var fixture = new SessionFixture();
        fixture.SendMany(5);
        var (sink, consumer) = fixture.Receive(fixture.Accept(), credit: 3);

        // In every position relative to those that are ready and those that are still held.
        fixture.Settle(sink.Deliveries[2], kind);
        fixture.Settle(sink.Deliveries[0], kind);
        fixture.Settle(sink.Deliveries[1], kind);
        consumer.UpdateCredit(10, drain: false);

        await Assert.That(string.Join(',', sink.Numbers())).IsEqualTo("1,2,3,1,2,3,4,5");
        await Assert.That(sink.Deliveries[3].DeliveryCount).IsEqualTo(expectedCount);
    }

    [Test]
    public async Task Receiver_continues_after_a_message_that_failed_too_often()
    {
        var fixture = new SessionFixture(maxDeliveryCount: 2);
        fixture.SendMany(2);
        var (sink, consumer) = fixture.Receive(fixture.Accept(), credit: 1);

        fixture.Settle(sink.Deliveries[^1], SettlementKind.Abandon);
        consumer.UpdateCredit(1, drain: false);
        consumer.UpdateCredit(1, drain: false);
        fixture.Settle(sink.Deliveries[1], SettlementKind.Abandon);

        await Assert.That(string.Join(',', sink.Numbers())).IsEqualTo("1,1,2");
        await Assert.That(fixture.DeadLetterQueue.PeekOne().EnqueuedSequenceNumber).IsEqualTo(1);
    }

    [Test]
    public async Task Receive_and_delete_removes_messages_and_the_empty_session()
    {
        var fixture = new SessionFixture();
        fixture.SendMany(3);
        var held = fixture.Accept();

        var (sink, _) = fixture.Receive(held, credit: 2, ReceiveMode.ReceiveAndDelete);
        await Assert.That(sink.Deliveries.All(delivery => delivery.LockToken == Guid.Empty && delivery.LockedUntil == default)).IsTrue();
        await Assert.That(fixture.Peek().Numbers().Single()).IsEqualTo(3);
        held.Release();
        held = fixture.Accept(null);
        fixture.Receive(held, credit: 2, ReceiveMode.ReceiveAndDelete);
        held.Release();

        await Assert.That(fixture.Sessions.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Settled_or_unknown_token_gives_the_right_error()
    {
        var fixture = new SessionFixture();
        fixture.SendMany(2);
        var held = fixture.Accept();
        var (sink, _) = fixture.Receive(held, credit: 2);
        var (first, second) = (sink.Deliveries[0], sink.Deliveries[1]);

        await Assert.That(fixture.Settle(first)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(fixture.Settle(first)).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(fixture.Settle(second, sessionId: "other")).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Entity.RenewLock(second.LockToken).Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(fixture.Entity.Settle(Guid.NewGuid(), new Settlement(SettlementKind.Complete)).Code)
            .IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Entity.Settle(Guid.Empty, new Settlement(SettlementKind.Complete)).Code)
            .IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Settle(second, sessionId: null)).IsEqualTo(BrokerErrorCode.None);

        held.Release();
        await Assert.That(fixture.Settle(first)).IsEqualTo(BrokerErrorCode.SessionLockLost);
    }

    [Test]
    public async Task Abandon_with_changed_properties_keeps_the_place_in_the_session()
    {
        var fixture = new SessionFixture();
        fixture.SendMany(2);
        var (sink, consumer) = fixture.Receive(fixture.Accept(), credit: 1);
        var settlement = new Settlement(SettlementKind.Abandon)
        {
            SessionId = "session",
            PropertiesToModify = [new("name", IsSystem: false, IsRemoval: false, PropertyValue.FromInt32(1))],
        };

        BrokerFixture.Require(fixture.Entity.Settle(sink.Deliveries.Single().LockToken, settlement));
        consumer.UpdateCredit(1, drain: false);

        await Assert.That(sink.Deliveries[1].SequenceNumber).IsEqualTo(1);
        await Assert.That(fixture.GetProperty(sink.Deliveries[1].Message, "name")).IsEqualTo(PropertyValue.FromInt32(1));
    }

    [Test]
    public async Task Peek_with_a_session_id_returns_its_messages_page_by_page_without_a_lock()
    {
        var fixture = new SessionFixture();
        for (var i = 0; i < 5; i++)
        {
            fixture.Send("a");
            fixture.Send("b");
        }

        fixture.Receive(fixture.Accept("a"), credit: 1);

        await Assert.That(string.Join(',', fixture.Peek("a", max: 2).Numbers())).IsEqualTo("1,3");
        await Assert.That(string.Join(',', fixture.Peek("a", from: 4, max: 2).Numbers())).IsEqualTo("5,7");
        await Assert.That(string.Join(',', fixture.Peek("a", from: 5).Numbers())).IsEqualTo("5,7,9");
        await Assert.That(string.Join(',', fixture.Peek("b", from: 3).Numbers())).IsEqualTo("4,6,8,10");
        await Assert.That(fixture.Peek("a", from: 10)).IsEmpty();
        await Assert.That(fixture.Peek("none")).IsEmpty();
        await Assert.That(fixture.Peek().Length).IsEqualTo(10);
    }

    [Test]
    public async Task Peek_with_a_session_id_returns_at_most_250_messages()
    {
        var fixture = new SessionFixture();
        fixture.SendMany(300);

        await Assert.That(fixture.Peek("session", max: 300).Length).IsEqualTo(250);
    }

    [Test]
    public async Task Receiving_by_sequence_number_needs_a_locked_session()
    {
        var fixture = new SessionFixture();
        var numbers = new long[] { 1 };
        BrokerErrorCode Receive(string? id) =>
            fixture.Entity.ReceiveBySequenceNumber(numbers, ReceiveMode.PeekLock, id, new OutgoingDelivery[1]).Error.Code;

        await Assert.That(Receive(null)).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(Receive("session")).IsEqualTo(BrokerErrorCode.SessionLockLost);
        fixture.Accept();

        // https://github.com/thomhurst/Route127/issues/29
        await Assert.That(Receive("session")).IsEqualTo(BrokerErrorCode.NotSupported);
    }

    [Test]
    public async Task Disabling_closes_consumers_and_keeps_session_locks()
    {
        var fixture = new SessionFixture();
        fixture.Send();
        var held = fixture.Accept();
        var (sink, _) = fixture.Receive(held, credit: 1);

        fixture.Update(queue => queue with { Status = "ReceiveDisabled" });

        await Assert.That(sink.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.EntityDisabled);
        await Assert.That(fixture.Settle(sink.Deliveries.Single())).IsEqualTo(BrokerErrorCode.None);
        fixture.Update(queue => queue with { Status = "Active" });
        await Assert.That(fixture.TryAccept().Error.Code).IsEqualTo(BrokerErrorCode.SessionCannotBeLocked);
        fixture.Send();
        await Assert.That(fixture.Receive(held, credit: 1).Sink.Numbers().Single()).IsEqualTo(2);
    }
}
