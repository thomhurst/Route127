namespace Route127.Azure.Broker.Tests;

/// <summary>Transactions that must not commit, because a settlement in them was not applied.</summary>
public class TransactionRefusalTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Refused_transaction_takes_work_but_only_rolls_back(bool commits)
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var locked = fixture.SendAndLock(queue);
        var used = fixture.Broker.Memory.UsedInBytes;
        var transaction = fixture.Begin();
        fixture.Send("queue", transaction, "before");

        fixture.Transactions.RefuseCommit(transaction);
        fixture.Send("queue", transaction, "after");
        await Assert.That(TransactionFixture.Settle(queue, locked, transaction)).IsEqualTo(BrokerErrorCode.None);
        var error = fixture.Transactions.Discharge(transaction, fail: !commits);

        await Assert.That(error).IsEqualTo(commits
            ? new BrokerError(BrokerErrorCode.TransactionRolledBack, "The transaction was rolled back. A message that was settled in it could not be settled.")
            : default);
        await Assert.That(TransactionFixture.Bodies(queue)).IsEquivalentTo(["body"]);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
        await Assert.That(fixture.Transactions.Counts).IsEqualTo((0, 0));
        await Assert.That(TransactionFixture.Settle(queue, locked, null)).IsEqualTo(BrokerErrorCode.None);
    }

    [Test]
    public async Task Refusal_changes_nothing_for_a_transaction_that_has_ended()
    {
        var fixture = new TransactionFixture();
        var transaction = fixture.Begin();
        fixture.End(transaction, commits: true);

        fixture.Transactions.RefuseCommit(transaction);

        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.TransactionUnknown);
        await Assert.That(fixture.Transactions.Counts).IsEqualTo((0, 0));
    }
}
