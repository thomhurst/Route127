using System.Collections.Concurrent;
using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <summary>Deleting messages without receiving them.</summary>
/// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/batch-delete</remarks>
public class BatchDeletionTests
{
    private static readonly TimeSpan Millisecond = TimeSpan.FromMilliseconds(1);

    [Test]
    public async Task Only_active_messages_are_deleted()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(3);
        var held = fixture.Lock(3);
        fixture.Settle(held[0], SettlementKind.Defer);
        fixture.Settle(held[1], SettlementKind.DeadLetter);
        fixture.Entity.Enqueue(TestMessages.CreateText(), new SendOptions { ScheduledEnqueueTime = fixture.Clock.GetUtcNow().AddHours(1) });
        fixture.SendMany(2);

        await Assert.That(Delete(fixture.Entity)).IsEqualTo(2);
        await Assert.That(Delete(fixture.Entity)).IsEqualTo(0);

        // Deferred, locked and scheduled.
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([1L, 3L, 4L], CollectionOrdering.Matching);
        await Assert.That(fixture.Settle(held[2], SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(BrokerFixture.Peek(fixture.DeadLetterQueue).Length).IsEqualTo(1);
        await Assert.That(fixture.Send()).IsEqualTo(7);
    }

    [Test]
    public async Task Message_of_the_same_millisecond_stays()
    {
        var fixture = new EntityFixture();
        var time = fixture.Clock.GetUtcNow();
        fixture.Send();
        fixture.Clock.Advance(Millisecond);
        fixture.Send();

        await Assert.That(Delete(fixture.Entity, before: time)).IsEqualTo(0);
        await Assert.That(Delete(fixture.Entity, before: time + Millisecond - TimeSpan.FromTicks(1))).IsEqualTo(0);
        await Assert.That(Delete(fixture.Entity, before: DateTimeOffset.MinValue)).IsEqualTo(0);
        await Assert.That(Delete(fixture.Entity, before: time + Millisecond)).IsEqualTo(1);
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([2L]);
    }

    // 1,500 messages are in two segments of the store.
    [Test]
    public async Task Oldest_messages_go_first_and_at_most_as_many_as_requested()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(1_500);

        await Assert.That(Delete(fixture.Entity, maxCount: 500)).IsEqualTo(500);
        await Assert.That(fixture.Entity.PeekOne().SequenceNumber).IsEqualTo(501);
        await Assert.That(Delete(fixture.Entity, maxCount: 600)).IsEqualTo(600);
        await Assert.That(fixture.Entity.PeekOne().SequenceNumber).IsEqualTo(1_101);
        await Assert.That(Delete(fixture.Entity, maxCount: 500)).IsEqualTo(400);
        await Assert.That(Delete(fixture.Entity, maxCount: 500)).IsEqualTo(0);
        await Assert.That(fixture.Entity.SizeInBytes).IsEqualTo(0);
    }

    // The older message has the higher number in the subqueue, because it was dead-lettered later.
    [Test]
    public async Task Newer_message_does_not_hide_an_older_one_in_the_dead_letter_queue()
    {
        var fixture = new EntityFixture();
        fixture.Send("old");
        fixture.Clock.Advance(TimeSpan.FromSeconds(1));
        var time = fixture.Clock.GetUtcNow();
        fixture.Send("new");
        var held = fixture.Lock(2);
        fixture.Settle(held[1], SettlementKind.DeadLetter);
        fixture.Settle(held[0], SettlementKind.DeadLetter);

        await Assert.That(Delete(fixture.Entity)).IsEqualTo(0);
        await Assert.That(Delete(fixture.DeadLetterQueue, before: time)).IsEqualTo(1);

        await Assert.That(fixture.DeadLetterQueue.PeekOne().EnqueuedTime).IsEqualTo(time);
        await Assert.That(BrokerFixture.Peek(fixture.DeadLetterQueue).Length).IsEqualTo(1);
    }

    // A newer message that stays must not stop later deliveries from finding it.
    [Test]
    public async Task Messages_that_stay_are_still_delivered_in_order()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(2);
        fixture.Clock.Advance(Millisecond);
        var time = fixture.Clock.GetUtcNow();
        fixture.SendMany(2);
        var returned = fixture.Lock()[0];

        await Assert.That(Delete(fixture.Entity, before: time)).IsEqualTo(1);
        fixture.Settle(returned, SettlementKind.Release);

        await Assert.That(fixture.Lock(10).Numbers()).IsEquivalentTo([1L, 3L, 4L], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Message_whose_lock_is_over_is_deleted_before_the_timer_rings()
    {
        var clock = new SilentClock();
        var entity = EntityFixture.CreateQueue(clock, BrokerFixture.CreateRewriter());
        BrokerFixture.Require(BrokerFixture.Send(entity));
        var (sink, consumer) = BrokerFixture.Receive(entity, credit: 1, ReceiveMode.PeekLock);
        consumer.Close();
        await Assert.That(Delete(entity)).IsEqualTo(0);

        clock.Now += EntityFixture.LockDuration;

        await Assert.That(Delete(entity)).IsEqualTo(1);
        await Assert.That(entity.Settle(sink.Deliveries[0].LockToken, new Settlement(SettlementKind.Complete)).Code)
            .IsEqualTo(BrokerErrorCode.MessageLockLost);
    }

    // Without a receiver, nothing has removed the expired message yet. Unconfirmed: that the count leaves it out.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Expired_message_expires_instead_of_being_deleted(bool isDeadLettered)
    {
        var fixture = new EntityFixture();
        fixture.Update(queue => queue with { DeadLetteringOnMessageExpiration = isDeadLettered });
        foreach (var minutes in (int[])[1, 5])
        {
            BrokerFixture.Require(fixture.Entity.Enqueue(
                TestMessages.CreateText(), new SendOptions { TimeToLive = TimeSpan.FromMinutes(minutes) }).Error);
        }

        fixture.Clock.Advance(TimeSpan.FromMinutes(1));

        await Assert.That(Delete(fixture.Entity)).IsEqualTo(1);
        await Assert.That(fixture.Peek()).IsEmpty();
        await Assert.That(BrokerFixture.Peek(fixture.DeadLetterQueue).Length).IsEqualTo(isDeadLettered ? 1 : 0);
    }

    // The heap keeps a few entries of messages that are gone.
    [Test]
    public async Task Deleted_messages_leave_no_deadlines()
    {
        var fixture = new EntityFixture();
        for (var i = 0; i < 1_000; i++)
        {
            BrokerFixture.Require(fixture.Entity.Enqueue(
                TestMessages.CreateText(), new SendOptions { TimeToLive = TimeSpan.FromMinutes(1) }).Error);
        }

        await Assert.That(Delete(fixture.Entity)).IsEqualTo(1_000);

        await Assert.That(fixture.Entity.ExpiryCounts.Entries).IsLessThanOrEqualTo(ExpiryTracker.MinimumEntries);
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Deleted_messages_leave_no_count_size_or_memory(bool requiresSession, bool isBySession)
    {
        var fixture = new BrokerFixture();
        BrokerFixture.Require(fixture.Namespace.CreateQueue(new QueueDescription("queue") { RequiresSession = requiresSession }));
        var entity = fixture.GetEntity();
        var memory = fixture.Memory.UsedInBytes;
        for (var i = 0; i < 10; i++)
        {
            BrokerFixture.Require(entity.Enqueue(
                TestMessages.CreateText(), new SendOptions { SessionId = requiresSession ? $"{i % 3}" : null }).Error);
        }

        var deleted = isBySession ? Enumerable.Range(0, 3).Sum(id => Delete(entity, sessionId: $"{id}")) : Delete(entity);
        await Assert.That(deleted).IsEqualTo(10);

        var info = fixture.Namespace.GetRuntimeInfo("queue")!.Value;
        await Assert.That((info.ActiveMessageCount, info.DeadLetterMessageCount, info.SizeInBytes)).IsEqualTo((0L, 0L, 0L));
        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(memory);
        if (requiresSession)
        {
            await Assert.That(((SessionManager)entity.Sessions!).Count).IsEqualTo(0);
        }
    }

    [Test]
    public async Task Copies_of_other_subscriptions_stay()
    {
        var fixture = new BrokerFixture();
        fixture.CreateTopic();
        fixture.CreateSubscription(name: "first");
        fixture.CreateSubscription(name: "second");
        var topic = fixture.GetEntity("topic");
        BrokerFixture.Require(BrokerFixture.Send(topic));

        await Assert.That(Delete(fixture.GetEntity("topic/Subscriptions/first"))).IsEqualTo(1);

        await Assert.That(BrokerFixture.Peek(fixture.GetEntity("topic/Subscriptions/first"))).IsEmpty();
        await Assert.That(BrokerFixture.Peek(fixture.GetEntity("topic/Subscriptions/second")).Length).IsEqualTo(1);
        await Assert.That(Delete(fixture.GetEntity("topic/Subscriptions/second"))).IsEqualTo(1);
        await Assert.That(fixture.Namespace.GetRuntimeInfo("topic")!.Value.SizeInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Id_of_a_deleted_message_stays_known()
    {
        var fixture = new BrokerFixture();
        BrokerFixture.Require(fixture.Namespace.CreateQueue(new QueueDescription("queue") { RequiresDuplicateDetection = true }));
        var entity = fixture.GetEntity();
        var options = new SendOptions { MessageId = "id" };
        BrokerFixture.Require(entity.Enqueue(TestMessages.CreateText(), options).Error);
        await Assert.That(Delete(entity)).IsEqualTo(1);

        BrokerFixture.Require(entity.Enqueue(TestMessages.CreateText(), options).Error);

        await Assert.That(BrokerFixture.Peek(entity)).IsEmpty();
    }

    [Test]
    public async Task Locked_session_keeps_only_the_message_that_was_delivered()
    {
        var fixture = new SessionFixture();
        fixture.SendMany(3);
        fixture.Send("other");
        var held = fixture.Accept();
        var (sink, consumer) = fixture.Receive(held, credit: 1);

        await Assert.That(Delete(fixture.Entity)).IsEqualTo(3);

        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([1L]);
        await Assert.That(fixture.Settle(sink.Deliveries[0])).IsEqualTo(BrokerErrorCode.None);
        var next = fixture.Send();
        consumer.UpdateCredit(1, drain: false);
        await Assert.That(sink.Deliveries[^1].SequenceNumber).IsEqualTo(next);
        await Assert.That(fixture.TryAccept("other").IsSuccess).IsTrue();
    }

    [Test]
    [Arguments("session")]
    [Arguments("")]
    public async Task Session_id_leaves_other_sessions_untouched(string sessionId)
    {
        var fixture = new SessionFixture();
        foreach (var id in (string[])[sessionId, "other", sessionId, "SESSION", sessionId])
        {
            fixture.Send(id);
        }

        await Assert.That(Delete(fixture.Entity, maxCount: 2, sessionId: sessionId)).IsEqualTo(2);
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([2L, 4L, 5L], CollectionOrdering.Matching);
        await Assert.That(Delete(fixture.Entity, sessionId: sessionId)).IsEqualTo(1);
        await Assert.That(Delete(fixture.Entity, sessionId: sessionId)).IsEqualTo(0);

        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([2L, 4L], CollectionOrdering.Matching);
        await Assert.That(fixture.List()).IsEquivalentTo(["SESSION", "other"], CollectionOrdering.Matching);
        await Assert.That(fixture.Sessions.Count).IsEqualTo(2);
        await Assert.That(fixture.TryAccept(null).Value!.SessionId).IsEqualTo("other");
    }

    [Test]
    public async Task Session_without_messages_has_nothing_to_delete()
    {
        var fixture = new SessionFixture();
        fixture.Send("other");
        fixture.Accept("locked");

        await Assert.That(Delete(fixture.Entity, sessionId: "unknown")).IsEqualTo(0);
        await Assert.That(Delete(fixture.Entity, sessionId: "locked")).IsEqualTo(0);

        await Assert.That(fixture.Peek().Length).IsEqualTo(1);
        await Assert.That(fixture.Sessions.Count).IsEqualTo(2);
    }

    [Test]
    public async Task Locked_deferred_and_scheduled_messages_of_the_session_stay()
    {
        var fixture = new SessionFixture();
        fixture.SendMany(4);
        var held = fixture.Accept();
        var (sink, consumer) = fixture.Receive(held, credit: 2);
        fixture.Settle(sink.Deliveries[0], SettlementKind.Defer);
        BrokerFixture.Require(fixture.Entity.Enqueue(
            TestMessages.CreateText(),
            new SendOptions { SessionId = "session", ScheduledEnqueueTime = fixture.Clock.GetUtcNow().AddHours(1) }).Error);

        await Assert.That(Delete(fixture.Entity, sessionId: "session")).IsEqualTo(2);

        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([1L, 2L, 5L], CollectionOrdering.Matching);
        await Assert.That(fixture.Settle(sink.Deliveries[1])).IsEqualTo(BrokerErrorCode.None);
        var next = fixture.Send();
        consumer.UpdateCredit(1, drain: false);
        await Assert.That(sink.Deliveries[^1].SequenceNumber).IsEqualTo(next);
    }

    [Test]
    public async Task Newer_messages_of_the_session_stay_and_are_delivered_in_order()
    {
        var fixture = new SessionFixture();
        fixture.SendMany(2);
        fixture.Clock.Advance(Millisecond);
        var time = fixture.Clock.GetUtcNow();
        fixture.SendMany(2);

        await Assert.That(Delete(fixture.Entity, before: time, sessionId: "session")).IsEqualTo(2);
        await Assert.That(Delete(fixture.Entity, before: time, sessionId: "session")).IsEqualTo(0);

        var (sink, _) = fixture.Receive(fixture.Accept(), credit: 10);
        await Assert.That(sink.Numbers()).IsEquivalentTo([3L, 4L], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Message_whose_session_lock_is_over_is_deleted_before_the_timer_rings()
    {
        var clock = new SilentClock();
        var fixture = new SessionFixture(clock: clock);
        fixture.Send();
        fixture.Receive(fixture.Accept(), credit: 1);
        await Assert.That(Delete(fixture.Entity, sessionId: "session")).IsEqualTo(0);

        clock.Now += SessionFixture.LockDuration;

        await Assert.That(Delete(fixture.Entity, sessionId: "session")).IsEqualTo(1);
        await Assert.That(fixture.Sessions.Count).IsEqualTo(0);
    }

    [Test]
    public async Task State_of_a_session_survives_the_deletion_of_its_messages()
    {
        var fixture = new SessionFixture();
        fixture.Send();
        var held = fixture.Accept();
        BrokerFixture.Require(fixture.Sessions.SetState("session", new byte[1], held));
        held.Release();

        await Assert.That(Delete(fixture.Entity, sessionId: "session")).IsEqualTo(1);

        await Assert.That(fixture.List()).IsEquivalentTo(["session"]);
        await Assert.That(fixture.TryAccept(null).Error.Code).IsEqualTo(BrokerErrorCode.Timeout);
        fixture.Accept();
        await Assert.That(fixture.Sessions.GetState("session").State!.Value.Length).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Session_id_is_refused_without_sessions_and_nothing_is_deleted(bool isDeadLetterQueue)
    {
        var fixture = new EntityFixture();
        fixture.Send();
        if (isDeadLetterQueue)
        {
            fixture.Settle(fixture.Lock()[0], SettlementKind.DeadLetter);
        }

        var entity = isDeadLetterQueue ? fixture.DeadLetterQueue : fixture.Entity;
        var result = entity.DeleteMessages(1, DateTimeOffset.MaxValue, "session");

        await Assert.That(result.Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(BrokerFixture.Peek(entity).Length).IsEqualTo(1);
    }

    [Test]
    public async Task Entity_that_does_not_let_clients_receive_refuses_and_keeps_its_messages()
    {
        var fixture = new EntityFixture();
        fixture.Send();
        fixture.Update(description => description with { Status = "ReceiveDisabled" });

        var result = fixture.Entity.DeleteMessages(1, DateTimeOffset.MaxValue, null);

        await Assert.That(result.Error.Code).IsEqualTo(BrokerErrorCode.EntityDisabled);
        fixture.Update(description => description with { Status = "Active" });
        await Assert.That(fixture.Peek().Length).IsEqualTo(1);
    }

    [Test]
    public async Task Each_message_is_either_deleted_or_delivered()
    {
        const int Messages = 20_000;
        var fixture = new EntityFixture();
        fixture.SendMany(Messages);
        var delivered = new ConcurrentBag<long>();
        var deleted = 0;
        using var start = new Barrier(3);
        var receivers = Enumerable.Range(0, 2).Select(_ => Task.Run(() =>
        {
            var sink = new RecordingDeliverySink();
            var consumer = fixture.AddConsumer(sink);
            start.SignalAndWait();
            int before;
            do
            {
                before = sink.Deliveries.Count;
                consumer.UpdateCredit(10, drain: true);
            }
            while (sink.Deliveries.Count > before);

            foreach (var number in sink.Numbers())
            {
                delivered.Add(number);
            }
        }));
        var deletion = Task.Run(() =>
        {
            start.SignalAndWait();
            int count;
            do
            {
                count = Delete(fixture.Entity, maxCount: 7);
                deleted += count;
            }
            while (count > 0);
        });

        await Task.WhenAll([.. receivers, deletion]);

        TestContext.Current!.Output.WriteLine($"{deleted} of {Messages} messages were deleted.");
        await Assert.That(delivered.Distinct().Count()).IsEqualTo(delivered.Count);
        await Assert.That(delivered.Count + deleted).IsEqualTo(Messages);
        await Assert.That(fixture.Entity.SizeInBytes).IsEqualTo(0);
    }

    private static int Delete(IMessageEntity entity, int maxCount = 5_000, DateTimeOffset? before = null, string? sessionId = null) =>
        BrokerFixture.Require(entity.DeleteMessages(maxCount, before ?? DateTimeOffset.MaxValue, sessionId));
}
