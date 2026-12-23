using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-transactions#transfers-and-send-via
public class TransactionTransferTests
{
    [Test]
    [Arguments("queue", true)]
    [Arguments("queue", false)]
    [Arguments("topic", true)]
    [Arguments("topic", false)]
    public async Task Message_goes_via_an_entity_after_the_commit(string via, bool commits)
    {
        var fixture = Create();
        var target = fixture.Entities.Get("target");
        var used = fixture.Broker.Memory.UsedInBytes;
        var transaction = fixture.Begin();

        fixture.SendVia(via, "target", transaction, "1");
        fixture.SendVia(via, "target", transaction, "2");
        fixture.Entities.Forward();
        await Assert.That(TransactionFixture.Bodies(target)).IsEmpty();
        await Assert.That(fixture.Entities.GetInfo(via).TransferMessageCount).IsEqualTo(0);
        await Assert.That(fixture.Entities.GetInfo(via).SizeInBytes).IsEqualTo(0);

        fixture.End(transaction, commits);
        await Assert.That(fixture.Entities.GetInfo(via).TransferMessageCount).IsEqualTo(commits ? 2 : 0);
        await Assert.That(fixture.Entities.GetInfo(via).SizeInBytes).IsEqualTo(commits ? 2 : 0);
        await Assert.That(TransactionFixture.Bodies(target)).IsEmpty();
        fixture.Entities.Forward();

        await Assert.That(TransactionFixture.Bodies(target)).IsEquivalentTo(commits ? (string[])["1", "2"] : [], CollectionOrdering.Matching);
        await Assert.That(fixture.Entities.GetInfo(via).TransferMessageCount).IsEqualTo(0);
        BrokerFixture.Require(target.DeleteMessages(10, DateTimeOffset.MaxValue, null).Error);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
    }

    [Test]
    [Arguments("queue", true)]
    [Arguments("queue", false)]
    [Arguments("topic", true)]
    [Arguments("topic", false)]
    public async Task Batch_goes_via_an_entity_as_one_step(string via, bool commits)
    {
        var fixture = Create();
        var target = fixture.Entities.Get("target");
        var used = fixture.Broker.Memory.UsedInBytes;
        var transaction = fixture.Begin();

        BrokerFixture.Require(SendBatch(fixture, via, "target", transaction, 3));
        await Assert.That(fixture.Entities.GetInfo(via).SizeInBytes).IsEqualTo(0);
        fixture.End(transaction, commits);
        await Assert.That(fixture.Entities.GetInfo(via).TransferMessageCount).IsEqualTo(commits ? 3 : 0);
        fixture.Entities.Forward();

        await Assert.That(TransactionFixture.Bodies(target)).IsEquivalentTo(commits ? (string[])["0", "1", "2"] : [], CollectionOrdering.Matching);
        BrokerFixture.Require(target.DeleteMessages(10, DateTimeOffset.MaxValue, null).Error);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
        await Assert.That(fixture.Entities.GetInfo(via).SizeInBytes).IsEqualTo(0);
    }

    // A transaction can have 100 messages.
    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    public async Task Batch_that_is_refused_sends_nothing(string via)
    {
        var fixture = Create();
        var used = fixture.Broker.Memory.UsedInBytes;
        var transaction = fixture.Begin();

        await Assert.That(SendBatch(fixture, via, "target", transaction, 101).Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(SendBatch(fixture, via, "missing", transaction, 2).Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
        BrokerFixture.Require(SendBatch(fixture, via, "target", transaction, 100));
        await Assert.That(SendBatch(fixture, via, "target", transaction, 1).Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        fixture.End(transaction, commits: true);
        fixture.Entities.Forward();

        await Assert.That(TransactionFixture.Bodies(fixture.Entities.Get("target")).Length).IsEqualTo(100);
    }

    [Test]
    [Arguments("queue", "queue")]
    [Arguments("queue/$DeadLetterQueue", "queue")]
    [Arguments("topic", "topic")]
    [Arguments("topic/Subscriptions/sub", "topic")]
    [Arguments("topic/Subscriptions/sub/$DeadLetterQueue", "topic")]
    public async Task Entity_has_the_path_of_the_queue_or_topic_that_a_transaction_covers(string path, string expected) =>
        await Assert.That(Create().Broker.GetEntity(path).TransactionPath).IsEqualTo(expected);

    [Test]
    public async Task Settlement_and_messages_to_several_entities_are_one_step()
    {
        var fixture = Create();
        var queue = fixture.Entities.Get("queue");
        var locked = fixture.SendAndLock(queue);
        var transaction = fixture.Begin();

        TransactionFixture.Settle(queue, locked, transaction);
        fixture.SendVia("queue", "target", transaction, "1");
        fixture.SendVia("queue", "topic", transaction, "2");
        fixture.SendVia("queue", "queue", transaction, "3");
        fixture.End(transaction, commits: true);
        fixture.Entities.Forward();

        await Assert.That(TransactionFixture.Bodies(queue)).IsEquivalentTo(["3"]);
        await Assert.That(TransactionFixture.Bodies(fixture.Entities.Get("target"))).IsEquivalentTo(["1"]);
        await Assert.That(TransactionFixture.Bodies(fixture.Entities.Get("topic/Subscriptions/sub"))).IsEquivalentTo(["2"]);
    }

    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    public async Task Destination_has_to_exist_when_the_message_is_sent(string via)
    {
        var fixture = Create();
        var transaction = fixture.Begin();

        await Assert.That(Send(via, "missing").Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(Send(via, "topic/Subscriptions/sub").Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(Send("topic/Subscriptions/sub", "target").Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        fixture.SendVia(via, "target", transaction);
        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.None);

        BrokerError Send(string path, string destination) =>
            fixture.Broker.GetEntity(path).EnqueueTransfer(destination, TestMessages.CreateText(), default, transaction).Error;
    }

    [Test]
    [Arguments("queue", true)]
    [Arguments("queue", false)]
    [Arguments("topic", true)]
    [Arguments("topic", false)]
    public async Task Destination_that_is_deleted_meanwhile_leads_to_the_subqueue_of_the_via_entity(string via, bool beforeCommit)
    {
        var fixture = Create();
        var transaction = fixture.Begin();
        fixture.SendVia(via, "target", transaction);
        if (!beforeCommit)
        {
            fixture.End(transaction, commits: true);
        }

        BrokerFixture.Require(fixture.Namespace.DeleteQueue("target"));
        if (beforeCommit)
        {
            fixture.End(transaction, commits: true);
        }

        fixture.Entities.Forward();

        var failed = ForwardingFixture.Peek(fixture.Entities.GetFailed(via)).Single();
        await Assert.That(fixture.Entities.GetReason(failed).Reason).IsEqualTo("EntityNotFound");
        await Assert.That(fixture.Entities.GetInfo(via).TransferMessageCount).IsEqualTo(0);
        await Assert.That(fixture.Entities.GetInfo(via).TransferDeadLetterMessageCount).IsEqualTo(1);
    }

    [Test]
    public async Task A_transfer_is_a_hop()
    {
        var fixture = Create();
        fixture.CreateQueue("e");
        foreach (var (name, next) in (IEnumerable<(string, string)>)[("d", "e"), ("c", "d"), ("b", "c"), ("a", "b")])
        {
            fixture.Entities.CreateQueue(name, next);
        }

        var transaction = fixture.Begin();
        fixture.SendVia("queue", "a", transaction, "far");
        fixture.SendVia("queue", "b", transaction, "near");
        fixture.End(transaction, commits: true);
        fixture.Entities.Forward();

        await Assert.That(TransactionFixture.Bodies(fixture.Entities.Get("e"))).IsEquivalentTo(["near"]);
        await Assert.That(TransactionFixture.Bodies(fixture.Entities.Get("d").DeadLetterQueue!)).IsEquivalentTo(["far"]);
    }

    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    public async Task Entity_with_waiting_transfers_is_in_use(string via)
    {
        var fixture = Create();
        var idle = (IIdleEntity)fixture.Broker.GetEntity(via);
        fixture.Advance(TimeSpan.FromMinutes(10));
        var sent = Now();
        var transaction = fixture.Begin();
        fixture.SendVia(via, "target", transaction);
        fixture.Advance(TimeSpan.FromMinutes(1));
        await Assert.That(idle.GetLastActivity(Now())).IsEqualTo(sent);

        fixture.End(transaction, commits: true);
        var committed = Now();
        fixture.Advance(TimeSpan.FromHours(1));
        await Assert.That(idle.GetLastActivity(Now())).IsEqualTo(Now());

        fixture.Entities.Forward();
        await Assert.That(idle.GetLastActivity(Now())).IsEqualTo(committed);

        long Now() => fixture.Broker.Clock.GetUtcNow().UtcTicks;
    }

    [Test]
    public async Task Via_entity_that_is_disabled_before_the_commit_rolls_it_back()
    {
        var fixture = Create();
        var transaction = fixture.Begin();
        fixture.SendVia("queue", "target", transaction);
        fixture.Entities.Update("queue", queue => queue with { Status = "SendDisabled" });

        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.TransactionRolledBack);
        fixture.Entities.Forward();
        await Assert.That(TransactionFixture.Bodies(fixture.Entities.Get("target"))).IsEmpty();
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    private static BrokerError SendBatch(TransactionFixture fixture, string via, string destination, IBrokerTransaction transaction, int count) =>
        fixture.Broker.GetEntity(via).EnqueueTransferBatch(
            destination, [.. Enumerable.Range(0, count).Select(i => new EnqueueItem(TestMessages.CreateText($"{i}"), default))], transaction);

    private static TransactionFixture Create()
    {
        var fixture = new TransactionFixture();
        fixture.CreateQueue();
        fixture.CreateQueue("target");
        fixture.Entities.Subscribe("topic", "sub");

        return fixture;
    }
}
