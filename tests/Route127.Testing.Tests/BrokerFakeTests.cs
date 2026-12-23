using Microsoft.Extensions.Time.Testing;
using Route127.Azure.Broker;

namespace Route127.Testing.Tests;

public class BrokerFakeTests
{
    private static readonly BrokerError Busy = new(BrokerErrorCode.ServerBusy);

    [Test]
    public async Task Sink_does_not_record_a_refused_delivery()
    {
        var sink = new RecordingDeliverySink { Capacity = 1 };

        var first = sink.TryDeliver(CreateDelivery(1));
        var second = sink.TryDeliver(CreateDelivery(2));

        await Assert.That(first).IsTrue();
        await Assert.That(second).IsFalse();
        await Assert.That(sink.Deliveries.Select(delivery => delivery.SequenceNumber)).IsEquivalentTo(new long[] { 1 });
        await Assert.That(sink.Refusals).IsEqualTo(1);
    }

    [Test]
    public async Task Sink_records_drains_and_the_reason_for_closing()
    {
        var sink = new RecordingDeliverySink();

        sink.OnDrained();
        sink.OnClosed(Busy);

        await Assert.That(sink.DrainedCalls).IsEqualTo(1);
        await Assert.That(sink.ClosedReasons.Single()).IsEqualTo(Busy);
    }

    [Test]
    public async Task Consumer_delivers_only_with_credit()
    {
        var sink = new RecordingDeliverySink();
        var consumer = new FakeConsumer(sink, default);

        var withoutCredit = consumer.Deliver(CreateDelivery(1));
        consumer.UpdateCredit(1, drain: false);
        var withCredit = consumer.Deliver(CreateDelivery(2));
        var afterCreditWasUsed = consumer.Deliver(CreateDelivery(3));

        await Assert.That(withoutCredit || afterCreditWasUsed).IsFalse();
        await Assert.That(withCredit).IsTrue();
        await Assert.That(sink.Deliveries.Single().SequenceNumber).IsEqualTo(2);
    }

    [Test]
    public async Task Consumer_skips_a_full_sink_until_it_is_writable()
    {
        var sink = new RecordingDeliverySink { Capacity = 0 };
        var consumer = new FakeConsumer(sink, default);
        consumer.UpdateCredit(1, drain: false);

        consumer.Deliver(CreateDelivery(1));
        sink.Capacity = 1;
        var whileBlocked = consumer.Deliver(CreateDelivery(1));
        consumer.NotifyWritable();
        var afterwards = consumer.Deliver(CreateDelivery(1));

        await Assert.That(whileBlocked).IsFalse();
        await Assert.That(afterwards).IsTrue();
        await Assert.That(sink.Refusals).IsEqualTo(1);
    }

    [Test]
    public async Task Consumer_completes_a_drain_once_and_only_when_asked()
    {
        var sink = new RecordingDeliverySink();
        var consumer = new FakeConsumer(sink, default);

        consumer.CompleteDrain();
        consumer.UpdateCredit(5, drain: true);
        consumer.CompleteDrain();
        consumer.CompleteDrain();

        await Assert.That(sink.DrainedCalls).IsEqualTo(1);
        await Assert.That(consumer.Credit).IsEqualTo(0u);
    }

    [Test]
    public async Task Consumer_delivers_nothing_after_it_was_closed()
    {
        var sink = new RecordingDeliverySink();
        var consumer = new FakeConsumer(sink, default);
        consumer.UpdateCredit(1, drain: true);

        consumer.Close();
        consumer.CompleteDrain();

        await Assert.That(consumer.Deliver(CreateDelivery(1))).IsFalse();
        await Assert.That(sink.DrainedCalls).IsEqualTo(0);
        await Assert.That(sink.ClosedReasons).IsEmpty();
    }

    [Test]
    public async Task Broker_finds_entities_without_regard_to_case()
    {
        var broker = new FakeBroker();
        var queue = broker.Add(new FakeMessageEntity("Orders"));

        var found = broker.TryGetEntity("orders", out var entity);

        await Assert.That(found).IsTrue();
        await Assert.That(entity).IsSameReferenceAs(queue);
        await Assert.That(broker.TryGetEntity("other", out _)).IsFalse();
    }

    [Test]
    public async Task Entity_numbers_and_records_messages()
    {
        var entity = new FakeMessageEntity("queue");
        var numbers = new long[2];

        var single = entity.Enqueue(TestMessages.CreateText("1"), new SendOptions { MessageId = "a" });
        var batch = entity.EnqueueBatch([new(TestMessages.CreateText("2"), default), new(TestMessages.CreateText("3"), default)], numbers);

        await Assert.That(single.SequenceNumber).IsEqualTo(1);
        await Assert.That(batch.IsSuccess).IsTrue();
        await Assert.That(numbers).IsEquivalentTo(new long[] { 2, 3 });
        await Assert.That(entity.Enqueued.Select(item => item.SequenceNumber)).IsEquivalentTo(new long[] { 1, 2, 3 });
        await Assert.That(entity.Enqueued[0].Options.MessageId).IsEqualTo("a");
    }

    [Test]
    public async Task Entity_returns_the_scripted_error_and_records_nothing()
    {
        var entity = new FakeMessageEntity("queue") { Error = Busy };
        var message = TestMessages.CreateText();
        var transaction = new FakeTransactionManager().Begin(new object()).Value!;

        BrokerError[] errors =
        [
            entity.GetSendLimit().Error,
            entity.Enqueue(message, default).Error,
            entity.EnqueueBatch([new(message, default)], new long[1]),
            entity.CancelScheduled([1]),
            entity.EnqueueTransfer("other", message, default, transaction).Error,
            entity.AddConsumer(new RecordingDeliverySink(), default).Error,
            entity.Settle(Guid.NewGuid(), new Settlement(SettlementKind.Complete)),
            entity.RenewLock(Guid.NewGuid()).Error,
            entity.Peek(1, null, new OutgoingDelivery[1]).Error,
            entity.ReceiveBySequenceNumber([1], ReceiveMode.PeekLock, null, new OutgoingDelivery[1]).Error,
            entity.DeleteMessages(1, default, null).Error,
        ];

        await Assert.That(errors.Distinct()).IsEquivalentTo([Busy]);
        await Assert.That(entity.Enqueued.Count + entity.EnqueuedTransfers.Count + entity.Cancellations.Count + entity.Consumers.Count
            + entity.Settlements.Count + entity.Renewals.Count + entity.Peeks.Count + entity.Receives.Count + entity.Deletions.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Entity_returns_stored_messages_up_to_the_size_of_the_destination()
    {
        var entity = new FakeMessageEntity("queue")
        {
            StoredMessages = [CreateDelivery(1), CreateDelivery(2), CreateDelivery(3)],
            DeletableMessages = 3,
        };
        var destination = new OutgoingDelivery[2];

        await Assert.That(entity.Peek(1, "session", destination).Value).IsEqualTo(2);
        await Assert.That(destination[1].SequenceNumber).IsEqualTo(2);
        await Assert.That(entity.Peeks.Single()).IsEqualTo(new RecordedPeek(1, "session", 2));
        await Assert.That(entity.ReceiveBySequenceNumber([1], ReceiveMode.PeekLock, null, destination).Value).IsEqualTo(1);
        await Assert.That(entity.DeleteMessages(2, default, null).Value).IsEqualTo(2);
        await Assert.That(entity.Peek(3, null, destination).Value).IsEqualTo(1);
        await Assert.That(destination[0].SequenceNumber).IsEqualTo(3);
    }

    [Test]
    public async Task Entity_receives_the_requested_messages_in_order_or_none()
    {
        var entity = new FakeMessageEntity("queue") { StoredMessages = [CreateDelivery(1), CreateDelivery(2), CreateDelivery(3)] };
        var destination = new OutgoingDelivery[2];
        BrokerErrorCode Receive(params long[] numbers) =>
            entity.ReceiveBySequenceNumber(numbers, ReceiveMode.PeekLock, null, destination).Error.Code;

        await Assert.That(Receive(3, 4)).IsEqualTo(BrokerErrorCode.MessageNotFound);
        await Assert.That(Receive(3, 3)).IsEqualTo(BrokerErrorCode.MessageNotFound);
        await Assert.That(Receive()).IsEqualTo(BrokerErrorCode.InvalidArgument);
        await Assert.That(destination.All(item => item == default)).IsTrue();
        await Assert.That(entity.Receives).IsEmpty();

        await Assert.That(Receive(3, 1)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(destination.Select(item => item.SequenceNumber).SequenceEqual([3L, 1L])).IsTrue();
        await Assert.That(entity.Receives.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Entity_reports_only_the_scripted_locks_as_lost()
    {
        var (lost, held) = (Guid.NewGuid(), Guid.NewGuid());
        var entity = new FakeMessageEntity("queue") { LostLocks = [lost] };

        await Assert.That(entity.RenewLock(lost).Error.Code).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(entity.Settle(lost, new Settlement(SettlementKind.Complete)).Code).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(entity.RenewLock(held).IsSuccess).IsTrue();
        await Assert.That(entity.Settle(held, new Settlement(SettlementKind.Complete)).IsSuccess).IsTrue();
        await Assert.That(entity.Renewals).IsEquivalentTo([held]);
        await Assert.That(entity.Settlements.Single().LockToken).IsEqualTo(held);
    }

    [Test]
    public async Task Session_is_locked_until_it_is_released()
    {
        var sessions = new FakeSessionManager();

        var first = await sessions.AcceptAsync("a", TimeSpan.Zero, CancellationToken.None);
        var second = await sessions.AcceptAsync("a", TimeSpan.Zero, CancellationToken.None);
        first.Value!.Release();
        var third = await sessions.AcceptAsync("a", TimeSpan.Zero, CancellationToken.None);
        first.Value.Release();

        await Assert.That(second.Error.Code).IsEqualTo(BrokerErrorCode.SessionCannotBeLocked);
        await Assert.That(third.IsSuccess).IsTrue();
        await Assert.That(sessions.RenewLock("a", third.Value).IsSuccess).IsTrue();
        await Assert.That(sessions.RenewLock("a", first.Value).Error.Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
    }

    [Test]
    public async Task Next_session_waits_until_one_is_available()
    {
        var sessions = new FakeSessionManager(new FakeTimeProvider());

        var accept = sessions.AcceptAsync(null, TimeSpan.FromSeconds(10), CancellationToken.None).AsTask();
        var completedEarly = accept.IsCompleted;
        sessions.MakeAvailable("a");

        await Assert.That(completedEarly).IsFalse();
        await Assert.That((await accept).Value!.SessionId).IsEqualTo("a");
    }

    [Test]
    public async Task Next_session_times_out_on_the_connection_clock()
    {
        var clock = new FakeTimeProvider();
        var sessions = new FakeSessionManager(clock);

        var accept = sessions.AcceptAsync(null, TimeSpan.FromSeconds(10), CancellationToken.None).AsTask();
        clock.Advance(TimeSpan.FromSeconds(10));

        await Assert.That((await accept).Error.Code).IsEqualTo(BrokerErrorCode.Timeout);
    }

    [Test]
    public async Task Next_session_with_a_time_out_of_zero_finds_an_available_session()
    {
        var sessions = new FakeSessionManager();
        sessions.MakeAvailable("a");

        var available = await sessions.AcceptAsync(null, TimeSpan.Zero, CancellationToken.None);
        var none = await sessions.AcceptAsync(null, TimeSpan.Zero, CancellationToken.None);

        await Assert.That(available.Value!.SessionId).IsEqualTo("a");
        await Assert.That(none.Error.Code).IsEqualTo(BrokerErrorCode.Timeout);
    }

    [Test]
    public async Task Cancelled_wait_leaves_the_session_for_the_next_caller()
    {
        var sessions = new FakeSessionManager(new FakeTimeProvider());
        using var cancellation = new CancellationTokenSource();

        var cancelled = sessions.AcceptAsync(null, TimeSpan.FromSeconds(10), cancellation.Token).AsTask();
        await cancellation.CancelAsync();
        await Assert.That(async () => await cancelled).Throws<OperationCanceledException>();
        sessions.MakeAvailable("a");

        await Assert.That((await sessions.AcceptAsync(null, TimeSpan.Zero, CancellationToken.None)).Value!.SessionId).IsEqualTo("a");
    }

    [Test]
    public async Task Session_state_needs_the_lock_and_tells_null_from_empty()
    {
        var sessions = new FakeSessionManager();
        var withoutLock = sessions.SetState("a", new byte[] { 1 });
        var sessionLock = (await sessions.AcceptAsync("a", TimeSpan.Zero, CancellationToken.None)).Value;

        var initial = sessions.GetState("a", sessionLock);
        sessions.SetState("a", ReadOnlyMemory<byte>.Empty, sessionLock);
        var empty = sessions.GetState("a");
        sessions.SetState("a", null, sessionLock);
        var cleared = sessions.GetState("a");

        await Assert.That(withoutLock.Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(initial.Error.IsSuccess).IsTrue();
        await Assert.That(initial.State.HasValue).IsFalse();
        await Assert.That(empty.State.HasValue).IsTrue();
        await Assert.That(cleared.State.HasValue).IsFalse();
        await Assert.That(sessions.List(null, 0, 10).Value!).IsEquivalentTo(["a"]);
    }

    [Test]
    public async Task Transaction_belongs_to_its_owner_until_it_ends()
    {
        var transactions = new FakeTransactionManager();
        var owner = new object();
        var transaction = transactions.Begin(owner).Value!;

        var found = transactions.Find(owner, transaction.Id.Span);
        var foundByOther = transactions.Find(new object(), transaction.Id.Span);
        var commit = transactions.Discharge(transaction, fail: false);
        var again = transactions.Discharge(transaction, fail: false);

        await Assert.That(found.Value).IsSameReferenceAs(transaction);
        await Assert.That(foundByOther.Error.Code).IsEqualTo(BrokerErrorCode.TransactionUnknown);
        await Assert.That(commit.IsSuccess).IsTrue();
        await Assert.That(again.Code).IsEqualTo(BrokerErrorCode.TransactionUnknown);
        await Assert.That(transactions.Discharges.Single()).IsEqualTo(new RecordedDischarge(transaction, Fail: false));
    }

    [Test]
    public async Task Rollback_ends_only_the_transactions_of_the_owner()
    {
        var transactions = new FakeTransactionManager();
        var owner = new object();
        var mine = transactions.Begin(owner).Value!;
        var other = transactions.Begin(new object()).Value!;

        transactions.RollbackAll(owner);

        await Assert.That(transactions.Active.Single()).IsSameReferenceAs(other);
        await Assert.That(transactions.Discharges.Single()).IsEqualTo(new RecordedDischarge(mine, Fail: true));
    }

    [Test]
    public async Task Failed_commit_is_recorded_as_a_rollback()
    {
        var transactions = new FakeTransactionManager { CommitError = Busy };
        var transaction = transactions.Begin(new object()).Value!;

        await Assert.That(transactions.Discharge(transaction, fail: false)).IsEqualTo(Busy);
        await Assert.That(transactions.Discharges.Single().Fail).IsTrue();
        await Assert.That(transactions.Active).IsEmpty();
    }

    [Test]
    public async Task Namespace_stores_pages_and_deletes_descriptions()
    {
        var manager = new FakeNamespaceManager();
        manager.CreateQueue(new QueueDescription("b"));
        manager.CreateQueue(new QueueDescription("a"));
        manager.UpdateQueue(new QueueDescription("A") { MaxDeliveryCount = 3 });

        await Assert.That(manager.CreateQueue(new QueueDescription("B")).Error.Code).IsEqualTo(BrokerErrorCode.EntityAlreadyExists);
        await Assert.That(manager.CreateTopic(new TopicDescription("b")).Error.Code).IsEqualTo(BrokerErrorCode.EntityAlreadyExists);
        await Assert.That(manager.UpdateQueue(new QueueDescription("c")).Error.Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(manager.GetQueue("a")!.MaxDeliveryCount).IsEqualTo(3);
        await Assert.That(manager.ListQueues(1, 5).Single().Name).IsEqualTo("b");
        await Assert.That(manager.DeleteQueue("a").IsSuccess).IsTrue();
        await Assert.That(manager.DeleteQueue("a").Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
    }

    [Test]
    public async Task Namespace_deletes_a_topic_with_its_subscriptions_and_rules()
    {
        var manager = new FakeNamespaceManager();
        manager.CreateTopic(new TopicDescription("t"));
        manager.CreateTopic(new TopicDescription("t2"));
        manager.CreateSubscription(new SubscriptionDescription("t", "s"), null);
        manager.CreateSubscription(new SubscriptionDescription("t2", "s"), new RuleDescription("first", new FalseFilter()));
        manager.CreateRule("t", "s", new RuleDescription("second", new TrueFilter()));

        await Assert.That(manager.ListRules("t", "s", 0, 10).Select(rule => rule.Name)).IsEquivalentTo(["$Default", "second"]);
        manager.DeleteTopic("t");

        await Assert.That(manager.GetSubscription("t", "s")).IsNull();
        await Assert.That(manager.GetRule("t", "s", "second")).IsNull();
        await Assert.That(manager.ListSubscriptions("t2", 0, 10).Count).IsEqualTo(1);
        await Assert.That(manager.GetRule("t2", "s", "first")).IsNotNull();
        await Assert.That(manager.CreateSubscription(new SubscriptionDescription("t", "s"), null).Error.Code)
            .IsEqualTo(BrokerErrorCode.EntityNotFound);
    }

    [Test]
    public async Task Namespace_returns_the_scripted_error_and_runtime_info()
    {
        var manager = new FakeNamespaceManager { Error = Busy };
        manager.SetRuntimeInfo("q", new EntityRuntimeInfo { ActiveMessageCount = 4 });

        await Assert.That(manager.CreateQueue(new QueueDescription("q")).Error).IsEqualTo(Busy);
        await Assert.That(manager.GetQueue("q")).IsNull();
        await Assert.That(manager.GetRuntimeInfo("Q")!.Value.ActiveMessageCount).IsEqualTo(4);
        await Assert.That(manager.GetRuntimeInfo("other")).IsNull();
    }

    private static OutgoingDelivery CreateDelivery(long sequenceNumber) =>
        new() { Message = TestMessages.CreateText(), SequenceNumber = sequenceNumber };
}
