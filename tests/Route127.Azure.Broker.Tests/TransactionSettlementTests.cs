using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

public class TransactionSettlementTests
{
    public static IEnumerable<(SettlementKind Kind, bool Commits)> Cases() =>
        from kind in Enum.GetValues<SettlementKind>() from commits in (bool[])[true, false] select (kind, commits);

    [Test]
    [MethodDataSource(nameof(Cases))]
    public async Task Settlement_takes_effect_at_the_commit(SettlementKind kind, bool commits)
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var locked = fixture.SendAndLock(queue);
        var before = queue.GetRuntimeInfo();
        var used = fixture.Broker.Memory.UsedInBytes;
        var transaction = fixture.Begin();
        var (sink, _) = BrokerFixture.Receive(queue, credit: 1, ReceiveMode.PeekLock);

        await Assert.That(TransactionFixture.Settle(queue, locked, transaction, kind)).IsEqualTo(BrokerErrorCode.None);

        await Assert.That(queue.GetRuntimeInfo()!.Value.ActiveMessageCount).IsEqualTo(before!.Value.ActiveMessageCount);
        await Assert.That(queue.GetRuntimeInfo()!.Value.DeadLetterMessageCount).IsEqualTo(0);
        await Assert.That(queue.PeekOne().State).IsEqualTo(MessageState.Active);
        await Assert.That(sink.Deliveries).IsEmpty();
        fixture.End(transaction, commits);

        if (!commits)
        {
            await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
            await Assert.That(sink.Deliveries).IsEmpty();
            await Assert.That(queue.PeekOne().DeliveryCount).IsEqualTo(0);
            await Assert.That(TransactionFixture.Settle(queue, locked, null, kind)).IsEqualTo(BrokerErrorCode.None);
        }

        await Assert.That(TransactionFixture.Settle(queue, locked, null, kind)).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(sink.Deliveries.Select(delivery => delivery.DeliveryCount)).IsEquivalentTo(kind switch
        {
            SettlementKind.Abandon => [1],
            SettlementKind.Release => [0],
            _ => (int[])[],
        });
        await Assert.That(queue.DeadLetterQueue!.GetContent().Count).IsEqualTo(kind == SettlementKind.DeadLetter ? 1 : 0);
        await Assert.That(queue.GetContent().Count).IsEqualTo(kind is SettlementKind.Complete or SettlementKind.DeadLetter ? 0 : 1);
        if (kind == SettlementKind.Defer)
        {
            await Assert.That(queue.PeekOne().State).IsEqualTo(MessageState.Deferred);
        }
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Changed_properties_appear_at_the_commit(bool commits)
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var locked = fixture.SendAndLock(queue);
        var used = fixture.Broker.Memory.UsedInBytes;
        var transaction = fixture.Begin();
        PropertyChange[] changes = [new("color", IsSystem: false, IsRemoval: false, PropertyValue.FromString("red"))];

        BrokerFixture.Require(queue.Settle(
            locked.LockToken, new Settlement(SettlementKind.Abandon) { PropertiesToModify = changes }, transaction));

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsGreaterThan(used);
        await Assert.That(GetColor()).IsNull();
        fixture.End(transaction, commits);
        await Assert.That(GetColor()).IsEqualTo(commits ? "red" : null);
        await Assert.That(fixture.Broker.Memory.UsedInBytes - used).IsEqualTo(queue.SizeInBytes - locked.Message.Bytes.Length);

        string? GetColor() => fixture.Broker.Properties.Create(queue.PeekOne().Message).TryGetUser("color", out var value)
            ? (string?)value.Reference
            : null;
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Abandon_that_uses_up_the_deliveries_dead_letters_the_message(bool commits)
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue(change: queue => queue with { MaxDeliveryCount = 1 });
        var locked = fixture.SendAndLock(queue);
        var transaction = fixture.Begin();
        TransactionFixture.Settle(queue, locked, transaction, SettlementKind.Abandon);

        fixture.End(transaction, commits);

        await Assert.That(queue.GetContent().Count).IsEqualTo(commits ? 0 : 1);
        await Assert.That(ForwardingFixture.Peek(queue.DeadLetterQueue!).Select(message => fixture.Entities.GetReason(message).Reason!))
            .IsEquivalentTo(commits ? [DeadLettering.MaxDeliveryCountExceeded] : (string[])[]);
    }

    [Test]
    public async Task Message_cannot_be_settled_twice()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var locked = fixture.SendAndLock(queue);
        var transaction = fixture.Begin();
        TransactionFixture.Settle(queue, locked, transaction);

        await Assert.That(TransactionFixture.Settle(queue, locked, transaction)).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(TransactionFixture.Settle(queue, locked, null)).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(TransactionFixture.Settle(queue, locked, null, SettlementKind.DeadLetter)).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(TransactionFixture.Settle(queue, locked, fixture.Begin())).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(queue.GetContent().Count).IsEqualTo(0);
    }

    [Test]
    public async Task Refused_settlement_changes_nothing()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        fixture.Entities.SendAndDeadLetter("queue");
        var dead = TransactionFixture.Lock(queue.DeadLetterQueue!).Single();
        var transaction = fixture.Begin();

        await Assert.That(TransactionFixture.Settle(queue.DeadLetterQueue!, dead, transaction, SettlementKind.DeadLetter))
            .IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(queue.Settle(Guid.NewGuid(), new Settlement(SettlementKind.Complete), transaction).Code)
            .IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(TransactionFixture.Settle(queue.DeadLetterQueue!, dead, transaction)).IsEqualTo(BrokerErrorCode.None);
        fixture.End(transaction, commits: true);
        await Assert.That(queue.DeadLetterQueue!.GetContent().Count).IsEqualTo(0);
    }

    [Test]
    public async Task Lock_does_not_end_before_the_transaction_and_a_commit_then_succeeds()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var locked = fixture.SendAndLock(queue);
        var transaction = fixture.Begin();
        TransactionFixture.Settle(queue, locked, transaction);
        var (sink, _) = BrokerFixture.Receive(queue, credit: 1);

        fixture.Advance(TimeSpan.FromSeconds(90));

        await Assert.That(sink.Deliveries).IsEmpty();
        await Assert.That(TransactionFixture.Settle(queue, locked, null)).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(sink.Deliveries).IsEmpty();
        await Assert.That(queue.GetContent().Count).IsEqualTo(0);
        await Assert.That(queue.LockCounts).IsEqualTo((0, 0));
    }

    [Test]
    public async Task Lock_whose_time_is_over_ends_with_the_rollback()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var locked = fixture.SendAndLock(queue);
        var transaction = fixture.Begin();
        TransactionFixture.Settle(queue, locked, transaction);
        var (sink, _) = BrokerFixture.Receive(queue, credit: 1);
        fixture.Advance(TimeSpan.FromSeconds(90));

        fixture.End(transaction, commits: false);

        await Assert.That(sink.Deliveries.Single().DeliveryCount).IsEqualTo(1);
        await Assert.That(TransactionFixture.Settle(queue, locked, null)).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(queue.LockCounts.Locks).IsEqualTo(0);
    }

    [Test]
    public async Task Lock_ends_at_its_time_after_a_rollback()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var locked = fixture.SendAndLock(queue);
        var transaction = fixture.Begin();
        TransactionFixture.Settle(queue, locked, transaction);
        fixture.Advance(TimeSpan.FromSeconds(30));
        fixture.End(transaction, commits: false);

        fixture.Advance(TimeSpan.FromSeconds(29));
        await Assert.That(queue.PeekOne().DeliveryCount).IsEqualTo(0);
        fixture.Advance(TimeSpan.FromSeconds(1));
        await Assert.That(queue.PeekOne().DeliveryCount).IsEqualTo(1);
    }

    [Test]
    public async Task Lock_of_a_settled_message_can_be_renewed()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var locked = fixture.SendAndLock(queue);
        var transaction = fixture.Begin();
        TransactionFixture.Settle(queue, locked, transaction);
        fixture.Advance(TimeSpan.FromSeconds(90));

        var renewed = queue.RenewLock(locked.LockToken);
        fixture.End(transaction, commits: false);

        await Assert.That(renewed.Value).IsEqualTo(fixture.Broker.Clock.GetUtcNow().AddMinutes(1));
        fixture.Advance(TimeSpan.FromSeconds(59));
        await Assert.That(TransactionFixture.Settle(queue, locked, null)).IsEqualTo(BrokerErrorCode.None);
    }

    [Test]
    public async Task Disabled_queue_does_not_stop_a_commit_that_only_settles()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var locked = fixture.SendAndLock(queue);
        var transaction = fixture.Begin();
        TransactionFixture.Settle(queue, locked, transaction);
        fixture.Entities.Update("queue", description => description with { Status = "Disabled" });

        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(queue.GetContent().Count).IsEqualTo(0);
    }

    [Test]
    public async Task Order_is_kept_when_several_messages_return()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        for (var i = 1; i <= 4; i++)
        {
            fixture.Send("queue", null, $"{i}");
        }

        var locked = TransactionFixture.Lock(queue, max: 4);
        var transaction = fixture.Begin();
        TransactionFixture.Settle(queue, locked[2], transaction, SettlementKind.Abandon);
        TransactionFixture.Settle(queue, locked[1], transaction);
        TransactionFixture.Settle(queue, locked[0], transaction, SettlementKind.Release);
        fixture.Send("queue", transaction, "5");
        var (sink, _) = BrokerFixture.Receive(queue, credit: 10);

        fixture.End(transaction, commits: true);

        await Assert.That(sink.Deliveries.Select(ForwardingFixture.GetBody)).IsEquivalentTo(["1", "3", "5"], CollectionOrdering.Matching);
    }
}
