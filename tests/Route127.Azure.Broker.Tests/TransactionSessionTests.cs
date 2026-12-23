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

    private static MessageEntity Create(TransactionFixture fixture) =>
        fixture.CreateQueue(change: queue => queue with { RequiresSession = true });

    private static async Task<ISessionLock> AcceptAsync(ISessionManager sessions) =>
        BrokerFixture.Require(await sessions.AcceptAsync(Session, TimeSpan.Zero, CancellationToken.None));

    private static RecordingDeliverySink Receive(MessageEntity queue, ISessionLock held)
    {
        var sink = new RecordingDeliverySink();
        BrokerFixture.Require(queue.AddConsumer(sink, new ConsumerOptions(ReceiveMode.PeekLock, held))).UpdateCredit(10, drain: false);

        return sink;
    }
}
