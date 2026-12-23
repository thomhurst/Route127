using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

public class TransactionSessionTests
{
    private const string Session = "session";

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task State_changes_at_the_commit(bool commits)
    {
        var fixture = new TransactionFixture();
        var sessions = Create(fixture).Sessions!;
        var held = await AcceptAsync(sessions);
        BrokerFixture.Require(sessions.SetState(Session, new byte[] { 1 }, held));
        var used = fixture.Broker.Memory.UsedInBytes;
        var transaction = fixture.Begin();

        BrokerFixture.Require(sessions.SetState(Session, new byte[] { 2, 2, 2 }, held, transaction));
        BrokerFixture.Require(sessions.SetState(Session, new byte[] { 3, 3 }, held, transaction));

        await Assert.That(sessions.GetState(Session, held).State!.Value.ToArray()).IsEquivalentTo(new byte[] { 1 });
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(
            used + 5 + MemoryOverhead.GetPendingState([2, 2, 2]) + MemoryOverhead.GetPendingState([3, 3]));
        fixture.End(transaction, commits);
        await Assert.That(sessions.GetState(Session, held).State!.Value.ToArray()).IsEquivalentTo(commits ? new byte[] { 3, 3 } : [1]);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used + (commits ? 1 : 0));
    }

    [Test]
    [Arguments(true, true)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(false, false)]
    public async Task Memory_budget_limits_how_often_state_is_cleared(bool isNull, bool commits)
    {
        const int Limit = 10_000;
        var fixture = new TransactionFixture(memoryBudgetInBytes: Limit);
        var sessions = Create(fixture).Sessions!;
        var held = await AcceptAsync(sessions);
        var used = fixture.Broker.Memory.UsedInBytes;
        var transaction = fixture.Begin();
        ReadOnlyMemory<byte>? state = isNull ? null : ReadOnlyMemory<byte>.Empty;

        // Each one takes at least a byte, so one of them must be refused.
        var error = default(BrokerError);
        for (var i = 0; error.IsSuccess && i < Limit; i++)
        {
            error = sessions.SetState(Session, state, held, transaction);
        }

        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        fixture.End(transaction, commits);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
    }

    [Test]
    [Arguments(false, true)]
    [Arguments(false, false)]
    [Arguments(true, true)]
    [Arguments(true, false)]
    public async Task State_keeps_its_room_when_the_current_one_shrinks(bool isTopic, bool commits)
    {
        const int Megabyte = 1024 * 1024;
        var fixture = new TransactionFixture();
        var path = isTopic ? "topic" : "queue";
        var sessions = CreateWithLargeStates(fixture, isTopic).Sessions!;
        var entity = fixture.Broker.GetEntity(path);
        var options = new SendOptions { SessionId = "other" };
        var held = await AcceptAsync(sessions);
        BrokerFixture.Require(entity.Enqueue(TopicFixture.CreateLarge(1023), options).Error);
        var used = fixture.Broker.Memory.UsedInBytes;
        BrokerFixture.Require(sessions.SetState(Session, new byte[Megabyte], held));
        await Assert.That(Send()).IsEqualTo(BrokerErrorCode.QuotaExceeded);

        // A state that is not larger fits in a full entity.
        var transaction = fixture.Begin();
        BrokerFixture.Require(sessions.SetState(Session, new byte[Megabyte], held, transaction));
        BrokerFixture.Require(sessions.SetState(Session, null, held));

        await Assert.That(Send()).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(fixture.Entities.GetInfo(path).SizeInBytes).IsEqualTo(1023L * Megabyte);

        // The current state can use the room meanwhile.
        BrokerFixture.Require(sessions.SetState(Session, new byte[Megabyte], held));
        BrokerFixture.Require(sessions.SetState(Session, null, held));
        fixture.End(transaction, commits);

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used + (commits ? Megabyte : 0));
        await Assert.That(Send()).IsEqualTo(commits ? BrokerErrorCode.QuotaExceeded : BrokerErrorCode.None);

        BrokerErrorCode Send() => entity.Enqueue(TestMessages.CreateText(), options).Error.Code;
    }

    [Test]
    [Arguments(true, true)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(false, false)]
    public async Task Room_for_states_is_kept_until_the_last_transaction_ends(bool firstCommits, bool secondCommits)
    {
        var fixture = new TransactionFixture();
        var queue = Create(fixture);
        var sessions = queue.Sessions!;
        var size = ((ITransactionTarget)queue).Size;
        var held = await AcceptAsync(sessions);
        BrokerFixture.Require(sessions.SetState(Session, new byte[4], held));
        var used = fixture.Broker.Memory.UsedInBytes - 4;
        var first = fixture.Begin();
        var second = fixture.Begin();
        BrokerFixture.Require(sessions.SetState(Session, new byte[10], held, first));
        BrokerFixture.Require(sessions.SetState(Session, new byte[7], held, second));

        // They replace each other, so the largest one is enough for all.
        await Assert.That((size.Bytes, size.PendingBytes)).IsEqualTo((10, 6));
        BrokerFixture.Require(sessions.SetState(Session, new byte[12], held));
        await Assert.That((size.Bytes, size.PendingBytes)).IsEqualTo((12, 0));
        BrokerFixture.Require(sessions.SetState(Session, new byte[1], held));
        await Assert.That((size.Bytes, size.PendingBytes)).IsEqualTo((12, 11));

        fixture.End(first, firstCommits);
        var current = firstCommits ? 10 : 1;
        await Assert.That((size.Bytes, size.PendingBytes)).IsEqualTo((12, 12 - current));
        fixture.End(second, secondCommits);

        current = secondCommits ? 7 : current;
        await Assert.That(sessions.GetState(Session, held).State!.Value.Length).IsEqualTo(current);
        await Assert.That((size.Bytes, size.PendingBytes)).IsEqualTo((current, 0));
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used + current);
    }

    [Test]
    public async Task State_can_be_cleared_and_is_checked_at_once()
    {
        var fixture = new TransactionFixture();
        var sessions = Create(fixture).Sessions!;
        var held = await AcceptAsync(sessions);
        BrokerFixture.Require(sessions.SetState(Session, new byte[] { 1 }, held));
        var transaction = fixture.Begin();

        await Assert.That(sessions.SetState(Session, new byte[256 * 1024 + 1], held, transaction).Code)
            .IsEqualTo(BrokerErrorCode.MessageSizeExceeded);
        await Assert.That(sessions.SetState("other", null, null, transaction).Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        BrokerFixture.Require(sessions.SetState(Session, null, held, transaction));
        await Assert.That(sessions.GetState(Session, held).State.HasValue).IsTrue();
        fixture.End(transaction, commits: true);

        await Assert.That(sessions.GetState(Session, held).State.HasValue).IsFalse();
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Session_lock_does_not_end_before_the_transaction(bool commits)
    {
        var fixture = new TransactionFixture();
        var queue = Create(fixture);
        var sessions = queue.Sessions!;
        fixture.Send("queue", null, "1", new SendOptions { SessionId = Session });
        fixture.Send("queue", null, "2", new SendOptions { SessionId = Session });
        var held = await AcceptAsync(sessions);
        var sink = Receive(queue, held);
        var transaction = fixture.Begin();
        await Assert.That(TransactionFixture.Settle(queue, sink.Deliveries[0], transaction)).IsEqualTo(BrokerErrorCode.None);
        BrokerFixture.Require(sessions.SetState(Session, new byte[] { 1 }, held, transaction));

        fixture.Advance(TimeSpan.FromSeconds(90));

        // Its time is over, so it is of no use to its receiver, but nobody else gets the session yet.
        await Assert.That(sink.ClosedReasons).IsEmpty();
        await Assert.That(sessions.RenewLock(Session, held).Error.Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That((await sessions.AcceptAsync(Session, TimeSpan.Zero, default)).Error.Code)
            .IsEqualTo(BrokerErrorCode.SessionCannotBeLocked);
        await Assert.That((await sessions.AcceptAsync(null, TimeSpan.Zero, default)).Error.Code).IsEqualTo(BrokerErrorCode.Timeout);
        fixture.End(transaction, commits);

        await Assert.That(sink.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        var next = await AcceptAsync(sessions);
        await Assert.That(Receive(queue, next).Deliveries.Select(ForwardingFixture.GetBody))
            .IsEquivalentTo(commits ? (string[])["2"] : ["1", "2"], CollectionOrdering.Matching);
        await Assert.That(sessions.GetState(Session, next).State.HasValue).IsEqualTo(commits);
    }

    [Test]
    public async Task Renewed_session_lock_stays_after_the_transaction()
    {
        var fixture = new TransactionFixture();
        var queue = Create(fixture);
        var sessions = queue.Sessions!;
        fixture.Send("queue", null, "1", new SendOptions { SessionId = Session });
        var held = await AcceptAsync(sessions);
        var sink = Receive(queue, held);
        var transaction = fixture.Begin();
        TransactionFixture.Settle(queue, sink.Deliveries[0], transaction);
        fixture.Advance(TimeSpan.FromSeconds(50));
        BrokerFixture.Require(sessions.RenewLock(Session, held).Error);
        fixture.Advance(TimeSpan.FromSeconds(50));

        fixture.End(transaction, commits: false);

        await Assert.That(TransactionFixture.Settle(queue, sink.Deliveries[0], null, SettlementKind.Abandon)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(sink.Deliveries.Count).IsEqualTo(2);

        // The new token of the same message is not settled.
        await Assert.That(TransactionFixture.Settle(queue, sink.Deliveries[1], null)).IsEqualTo(BrokerErrorCode.None);
        fixture.Advance(TimeSpan.FromSeconds(10));
        await Assert.That(sink.ClosedReasons.Count).IsEqualTo(1);
    }

    [Test]
    [Arguments(SettlementKind.Abandon)]
    [Arguments(SettlementKind.Release)]
    public async Task Message_that_a_commit_returned_can_be_settled_again(SettlementKind kind)
    {
        var fixture = new TransactionFixture();
        var queue = Create(fixture);
        fixture.Send("queue", null, "1", new SendOptions { SessionId = Session });
        var sink = Receive(queue, await AcceptAsync(queue.Sessions!));
        var transaction = fixture.Begin();
        TransactionFixture.Settle(queue, sink.Deliveries[0], transaction, kind);

        await Assert.That(TransactionFixture.Settle(queue, sink.Deliveries[0], null)).IsEqualTo(BrokerErrorCode.NotAllowed);
        fixture.End(transaction, commits: true);

        await Assert.That(sink.Deliveries.Count).IsEqualTo(2);
        await Assert.That(TransactionFixture.Settle(queue, sink.Deliveries[1], null)).IsEqualTo(BrokerErrorCode.None);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Released_session_is_available_after_the_transaction(bool commits)
    {
        var fixture = new TransactionFixture();
        var queue = Create(fixture);
        var sessions = queue.Sessions!;
        fixture.Send("queue", null, "1", new SendOptions { SessionId = Session });
        fixture.Send("queue", null, "2", new SendOptions { SessionId = Session });
        var held = await AcceptAsync(sessions);
        var sink = Receive(queue, held);
        var transaction = fixture.Begin();
        TransactionFixture.Settle(queue, sink.Deliveries[0], transaction);

        held.Release();
        held.Release();

        await Assert.That(sink.ClosedReasons.Count).IsEqualTo(1);
        await Assert.That((await sessions.AcceptAsync(Session, TimeSpan.Zero, default)).Error.Code)
            .IsEqualTo(BrokerErrorCode.SessionCannotBeLocked);
        await Assert.That(sessions.GetState(Session, held).Error.Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        var waiting = sessions.AcceptAsync(null, TimeSpan.FromMinutes(1), default).AsTask();
        await Assert.That(waiting.IsCompleted).IsFalse();
        fixture.End(transaction, commits);

        var next = Receive(queue, BrokerFixture.Require(await waiting));
        await Assert.That(next.Deliveries.Select(ForwardingFixture.GetBody))
            .IsEquivalentTo(commits ? (string[])["2"] : ["1", "2"], CollectionOrdering.Matching);
        await Assert.That(next.Deliveries.All(delivery => delivery.DeliveryCount == 0)).IsTrue();
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Deleting_the_messages_of_a_session_leaves_those_of_a_transaction(bool commits)
    {
        var fixture = new TransactionFixture();
        var queue = Create(fixture);
        var options = new SendOptions { SessionId = Session };
        fixture.Send("queue", null, "settled", options);
        fixture.Send("queue", null, "ready", options);
        var held = await AcceptAsync(queue.Sessions!);
        var sink = Receive(queue, held, credit: 1);
        var transaction = fixture.Begin();
        await Assert.That(TransactionFixture.Settle(queue, sink.Deliveries.Single(), transaction)).IsEqualTo(BrokerErrorCode.None);
        fixture.Send("queue", transaction, "sent", options);

        await Assert.That(BrokerFixture.Require(queue.DeleteMessages(10, DateTimeOffset.MaxValue, Session))).IsEqualTo(1);

        await Assert.That(TransactionFixture.Bodies(queue)).IsEquivalentTo(["settled"]);
        fixture.End(transaction, commits);
        await Assert.That(TransactionFixture.Bodies(queue)).IsEquivalentTo([commits ? "sent" : "settled"]);
    }

    [Test]
    public async Task Deleted_queue_ends_everything()
    {
        var fixture = new TransactionFixture();
        var queue = Create(fixture);
        fixture.Send("queue", null, "1", new SendOptions { SessionId = Session });
        var held = await AcceptAsync(queue.Sessions!);
        var sink = Receive(queue, held);
        var transaction = fixture.Begin();
        TransactionFixture.Settle(queue, sink.Deliveries[0], transaction);
        BrokerFixture.Require(queue.Sessions!.SetState(Session, new byte[10], held, transaction));
        BrokerFixture.Require(fixture.Namespace.DeleteQueue("queue"));

        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.TransactionRolledBack);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Deleted_subscription_returns_the_room_for_a_state()
    {
        var fixture = new TransactionFixture();
        var subscription = CreateWithLargeStates(fixture, isTopic: true);
        var size = ((ITransactionTarget)subscription).Size;
        var held = await AcceptAsync(subscription.Sessions!);
        BrokerFixture.Require(subscription.Sessions!.SetState(Session, new byte[4], held));
        var transaction = fixture.Begin();
        BrokerFixture.Require(subscription.Sessions.SetState(Session, new byte[10], held, transaction));
        BrokerFixture.Require(fixture.Namespace.DeleteSubscription("topic", "sub"));

        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.TransactionRolledBack);
        await Assert.That((size.Bytes, size.PendingBytes)).IsEqualTo((0, 0));
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    /// <summary>Creates a queue or a subscription with sessions, room for 1 GB, and states of up to 1 MB.</summary>
    private static MessageEntity CreateWithLargeStates(TransactionFixture fixture, bool isTopic)
    {
        if (!isTopic)
        {
            return fixture.CreateQueue(change: queue => queue with
            {
                RequiresSession = true, MaxSizeInMegabytes = 1024, MaxMessageSizeInKilobytes = 1024,
            });
        }

        BrokerFixture.Require(fixture.Namespace.CreateTopic(
            new TopicDescription("topic") { MaxSizeInMegabytes = 1024, MaxMessageSizeInKilobytes = 1024 }));
        BrokerFixture.Require(fixture.Namespace.CreateSubscription(
            new SubscriptionDescription("topic", "sub") { RequiresSession = true }, defaultRule: null));

        return (MessageEntity)fixture.Broker.GetEntity("topic/Subscriptions/sub");
    }

    private static MessageEntity Create(TransactionFixture fixture) =>
        fixture.CreateQueue(change: queue => queue with { RequiresSession = true });

    private static async Task<ISessionLock> AcceptAsync(ISessionManager sessions) =>
        BrokerFixture.Require(await sessions.AcceptAsync(Session, TimeSpan.Zero, CancellationToken.None));

    private static RecordingDeliverySink Receive(MessageEntity queue, ISessionLock held, uint credit = 10)
    {
        var sink = new RecordingDeliverySink();
        BrokerFixture.Require(queue.AddConsumer(sink, new ConsumerOptions(ReceiveMode.PeekLock, held))).UpdateCredit(credit, drain: false);

        return sink;
    }
}
