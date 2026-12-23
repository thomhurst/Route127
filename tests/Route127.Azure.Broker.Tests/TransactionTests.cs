using System.Runtime.CompilerServices;
using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-transactions
public class TransactionTests
{
    private const string SeveralGroups = "A transaction cannot span multiple top-level entities, such as queues or topics.";

    [Test]
    public async Task Sent_messages_appear_at_the_commit_in_the_order_of_the_sends()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var before = queue.GetRuntimeInfo();
        var (sink, _) = BrokerFixture.Receive(queue, credit: 1, ReceiveMode.PeekLock);
        var transaction = fixture.Begin();
        var numbers = new long[2];

        await Assert.That(fixture.Send("queue", transaction, "1")).IsEqualTo(0);
        BrokerFixture.Require(queue.EnqueueBatch(
            [new(TestMessages.CreateText("2"), default), new(TestMessages.CreateText("3"), default)], numbers, transaction));
        fixture.Send("queue", null, "other");

        await Assert.That(numbers).IsEquivalentTo([0L, 0L]);
        await Assert.That(TransactionFixture.Bodies(queue)).IsEquivalentTo(["other"]);
        await Assert.That(queue.GetRuntimeInfo()!.Value.SizeInBytes).IsEqualTo(before!.Value.SizeInBytes + 5);
        await Assert.That(sink.Deliveries.Count).IsEqualTo(1);

        fixture.Advance(TimeSpan.FromSeconds(10));
        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.None);

        var peeked = ForwardingFixture.Peek(queue);
        await Assert.That(peeked.Select(ForwardingFixture.GetBody)).IsEquivalentTo(["other", "1", "2", "3"], CollectionOrdering.Matching);
        await Assert.That(peeked.Numbers()).IsEquivalentTo([1L, 2, 3, 4], CollectionOrdering.Matching);
        await Assert.That(peeked.Skip(1).All(message => message.EnqueuedTime == fixture.Broker.Clock.GetUtcNow())).IsTrue();
        await Assert.That(queue.GetRuntimeInfo()!.Value.ActiveMessageCount).IsEqualTo(4);
    }

    [Test]
    public async Task Commit_delivers_to_a_consumer_that_waits()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var (sink, _) = BrokerFixture.Receive(queue, credit: 5);
        var transaction = fixture.Begin();
        fixture.Send("queue", transaction, "1");
        fixture.Send("queue", transaction, "2");
        await Assert.That(sink.Deliveries).IsEmpty();

        fixture.End(transaction, commits: true);

        await Assert.That(sink.Deliveries.Select(ForwardingFixture.GetBody)).IsEquivalentTo(["1", "2"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Rollback_leaves_nothing_behind()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        fixture.CreateQueue("target");
        var used = fixture.Broker.Memory.UsedInBytes;
        var transaction = fixture.Begin();
        fixture.Send("queue", transaction);
        fixture.Send("queue", transaction, options: new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddHours(1) });
        fixture.SendVia("queue", "target", transaction);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsGreaterThan(used);

        fixture.End(transaction, commits: false);

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
        await Assert.That(TransactionFixture.Bodies(queue)).IsEmpty();
        await Assert.That(fixture.Transactions.Counts).IsEqualTo((0, 0));

        // The scheduled message had a number, which is not used again.
        await Assert.That(fixture.Send("queue", null)).IsEqualTo(2);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Memory_is_the_same_as_without_a_transaction(bool commits)
    {
        var plain = Create();
        var empty = plain.Broker.Memory.UsedInBytes;
        SendAll(plain, null);
        var fixture = Create();
        var transaction = fixture.Begin();

        SendAll(fixture, transaction);
        fixture.End(transaction, commits);

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(commits ? plain.Broker.Memory.UsedInBytes : empty);
        await Assert.That(fixture.Entities.GetInfo("topic").SizeInBytes).IsEqualTo(commits ? plain.Entities.GetInfo("topic").SizeInBytes : 0);

        static TransactionFixture Create()
        {
            var fixture = new TransactionFixture();
            BrokerFixture.Require(fixture.Namespace.CreateTopic(new TopicDescription("topic") { RequiresDuplicateDetection = true }));
            fixture.Entities.Subscribe("topic", "plain");
            BrokerFixture.Require(fixture.Namespace.CreateSubscription(
                new SubscriptionDescription("topic", "sessions") { RequiresSession = true }, null));

            return fixture;
        }

        static void SendAll(TransactionFixture fixture, IBrokerTransaction? transaction)
        {
            var later = fixture.Broker.Clock.GetUtcNow().AddHours(1);
            fixture.Send("topic", transaction, "1", new SendOptions { MessageId = "a", SessionId = "s" });
            fixture.Send("topic", transaction, "2", new SendOptions { MessageId = "b" });
            fixture.Send("topic", transaction, "again", new SendOptions { MessageId = "a", SessionId = "s" });
            fixture.Send("topic", transaction, "3", new SendOptions { MessageId = "c", ScheduledEnqueueTime = later });
        }
    }

    [Test]
    public async Task Memory_is_reserved_when_a_message_is_sent()
    {
        var fixture = new TransactionFixture(memoryBudgetInBytes: 10_000);
        fixture.CreateQueue();
        var transaction = fixture.Begin();
        fixture.Send("queue", transaction, new string('a', 6_000));

        var error = fixture.Broker.GetEntity().Enqueue(TestMessages.CreateText(new string('b', 6_000)), default, transaction).Error;

        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        fixture.End(transaction, commits: true);
        await Assert.That(TransactionFixture.Bodies(fixture.Entities.Get("queue")).Length).IsEqualTo(1);
    }

    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    public async Task Entity_size_is_reserved_when_a_message_is_sent(string path)
    {
        var fixture = new TransactionFixture();
        fixture.CreateQueue(change: queue => queue with { MaxSizeInMegabytes = 1024, MaxMessageSizeInKilobytes = 1024 });
        BrokerFixture.Require(fixture.Namespace.CreateTopic(new TopicDescription("topic") { MaxSizeInMegabytes = 1024 }));
        fixture.Entities.Subscribe("topic", "sub");
        var entity = fixture.Broker.GetEntity(path);
        var transaction = fixture.Begin();

        BrokerFixture.Require(entity.Enqueue(TopicFixture.CreateLarge(1000), default, transaction).Error);
        await Assert.That(entity.Enqueue(TopicFixture.CreateLarge(100), default, transaction).Error.Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(entity.Enqueue(TopicFixture.CreateLarge(100), default).Error.Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(fixture.Entities.GetInfo(path).SizeInBytes).IsEqualTo(0);

        fixture.End(transaction, commits: false);
        await Assert.That(entity.Enqueue(TopicFixture.CreateLarge(100), default).Error.IsSuccess).IsTrue();
    }

    [Test]
    public async Task Id_has_16_bytes_and_belongs_to_one_owner()
    {
        var fixture = new TransactionFixture();
        var transaction = fixture.Begin();
        var other = fixture.Begin();

        await Assert.That(transaction.Id.Length).IsEqualTo(16);
        await Assert.That(transaction.Id.Span.SequenceEqual(other.Id.Span)).IsFalse();
        await Assert.That(fixture.Transactions.Find(fixture.Owner, transaction.Id.Span).Value).IsSameReferenceAs(transaction);
        await Assert.That(Find(new object(), transaction.Id)).IsEqualTo(BrokerErrorCode.TransactionUnknown);
        await Assert.That(Find(fixture.Owner, new byte[16])).IsEqualTo(BrokerErrorCode.TransactionUnknown);
        await Assert.That(Find(fixture.Owner, transaction.Id[..15])).IsEqualTo(BrokerErrorCode.TransactionUnknown);
        await Assert.That(Find(fixture.Owner, default)).IsEqualTo(BrokerErrorCode.TransactionUnknown);

        BrokerErrorCode Find(object owner, ReadOnlyMemory<byte> id) => fixture.Transactions.Find(owner, id.Span).Error.Code;
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Discharged_transaction_is_unknown(bool commits)
    {
        var fixture = new TransactionFixture();
        fixture.CreateQueue();
        var transaction = fixture.Begin();
        fixture.Send("queue", transaction);
        fixture.End(transaction, commits);

        await Assert.That(fixture.Transactions.Find(fixture.Owner, transaction.Id.Span).Error.Code).IsEqualTo(BrokerErrorCode.TransactionUnknown);
        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.TransactionUnknown);
        await Assert.That(fixture.Broker.GetEntity().Enqueue(TestMessages.CreateText(), default, transaction).Error.Code)
            .IsEqualTo(BrokerErrorCode.TransactionUnknown);
        await Assert.That(TransactionFixture.Bodies(fixture.Entities.Get("queue")).Length).IsEqualTo(commits ? 1 : 0);
    }

    [Test]
    public async Task Transaction_without_operations_can_end()
    {
        var fixture = new TransactionFixture();

        await Assert.That(fixture.Commit(fixture.Begin())).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(fixture.Rollback(fixture.Begin())).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(new TransactionFixture().Commit(fixture.Begin())).IsEqualTo(BrokerErrorCode.TransactionUnknown);
    }

    [Test]
    public async Task End_of_the_owner_rolls_back_only_its_transactions()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var locked = fixture.SendAndLock(queue);
        var mine = fixture.Begin();
        var other = fixture.Begin(new object());
        fixture.Send("queue", mine, "mine");
        TransactionFixture.Settle(queue, locked, mine);
        fixture.Send("queue", other, "other");

        fixture.Transactions.RollbackAll(fixture.Owner);
        fixture.Transactions.RollbackAll(fixture.Owner);

        await Assert.That(fixture.Commit(mine)).IsEqualTo(BrokerErrorCode.TransactionUnknown);
        await Assert.That(TransactionFixture.Settle(queue, locked, null)).IsEqualTo(BrokerErrorCode.None);
        fixture.End(other, commits: true);
        await Assert.That(TransactionFixture.Bodies(queue)).IsEquivalentTo(["other"]);
        await Assert.That(fixture.Transactions.Counts).IsEqualTo((0, 0));
    }

    [Test]
    public async Task Only_one_top_level_entity_can_take_part()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var other = fixture.CreateQueue("other");
        fixture.Entities.Subscribe("topic", "sub");
        var locked = fixture.SendAndLock(other);
        var transaction = fixture.Begin();
        fixture.Send("queue", transaction);

        foreach (var error in (BrokerError[])[
            other.Enqueue(TestMessages.CreateText(), default, transaction).Error,
            fixture.Broker.GetEntity("topic").Enqueue(TestMessages.CreateText(), default, transaction).Error,
            other.Settle(locked.LockToken, new Settlement(SettlementKind.Complete), transaction),
            other.CancelScheduled([1], transaction),
            other.EnqueueTransfer("queue", TestMessages.CreateText(), default, transaction).Error])
        {
            await Assert.That(error).IsEqualTo(new BrokerError(BrokerErrorCode.NotAllowed, SeveralGroups));
        }

        // The transaction can still be used.
        fixture.Send("queue", transaction);
        fixture.End(transaction, commits: true);
        await Assert.That(TransactionFixture.Bodies(queue).Length).IsEqualTo(2);
        await Assert.That(TransactionFixture.Bodies(other).Length).IsEqualTo(1);
        await Assert.That(TransactionFixture.Settle(other, locked, null)).IsEqualTo(BrokerErrorCode.None);
    }

    [Test]
    public async Task Failed_operation_does_not_decide_which_entity_takes_part()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        fixture.CreateQueue("other");
        var transaction = fixture.Begin();

        await Assert.That(queue.Settle(Guid.NewGuid(), new Settlement(SettlementKind.Complete), transaction).Code)
            .IsEqualTo(BrokerErrorCode.MessageLockLost);
        fixture.Send("other", transaction);

        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.None);
    }

    [Test]
    public async Task Subqueues_belong_to_their_queue()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        fixture.Entities.SendAndDeadLetter("queue", "dead");
        var dead = TransactionFixture.Lock(queue.DeadLetterQueue!).Single();
        var transaction = fixture.Begin();
        await Assert.That(TransactionFixture.Settle(queue.DeadLetterQueue!, dead, transaction)).IsEqualTo(BrokerErrorCode.None);
        fixture.Send("queue", transaction, "again");

        fixture.End(transaction, commits: true);

        await Assert.That(TransactionFixture.Bodies(queue)).IsEquivalentTo(["again"]);
        await Assert.That(TransactionFixture.Bodies(queue.DeadLetterQueue!)).IsEmpty();
    }

    [Test]
    public async Task The_101st_message_is_refused_and_the_transaction_stays_usable()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        fixture.CreateQueue("target");
        var locked = fixture.SendAndLock(queue);
        var later = fixture.Broker.Clock.GetUtcNow().AddHours(1);
        var transaction = fixture.Begin();
        for (var i = 0; i < 95; i++)
        {
            fixture.Send("queue", transaction);
        }

        // Every way to send counts, but no settlement does.
        fixture.Send("queue", transaction, options: new SendOptions { ScheduledEnqueueTime = later });
        fixture.SendVia("queue", "target", transaction);
        await Assert.That(TransactionFixture.Settle(queue, locked, transaction)).IsEqualTo(BrokerErrorCode.None);
        var item = new EnqueueItem(TestMessages.CreateText("batch"), default);
        var used = fixture.Broker.Memory.UsedInBytes;

        var refused = queue.EnqueueBatch([item, item, item, item], new long[4], transaction);
        await Assert.That(refused)
            .IsEqualTo(new BrokerError(BrokerErrorCode.QuotaExceeded, "Can't send more than 100 messages in a single transaction."));
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
        BrokerFixture.Require(queue.EnqueueBatch([item, item, item], new long[3], transaction));
        await Assert.That(queue.Enqueue(item.Message, default, transaction).Error.Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(queue.EnqueueTransfer("target", item.Message, default, transaction).Error.Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);

        fixture.End(transaction, commits: true);
        await Assert.That(queue.GetRuntimeInfo()!.Value.ActiveMessageCount).IsEqualTo(98);
        await Assert.That(queue.GetRuntimeInfo()!.Value.TransferMessageCount).IsEqualTo(1);
    }

    [Test]
    [Arguments("queue", true)]
    [Arguments("queue", false)]
    [Arguments("topic", true)]
    [Arguments("topic", false)]
    public async Task Scheduled_message_gets_its_number_at_once(string path, bool commits)
    {
        var fixture = new TransactionFixture();
        var store = path == "queue" ? fixture.CreateQueue() : fixture.Entities.Subscribe("topic", "sub");
        var time = fixture.Broker.Clock.GetUtcNow().AddMinutes(1);
        fixture.Send(path, null, "1");
        var transaction = fixture.Begin();

        await Assert.That(fixture.Send(path, transaction, "3", new SendOptions { ScheduledEnqueueTime = time })).IsEqualTo(2);
        await Assert.That(fixture.Send(path, null, "2")).IsEqualTo(3);
        await Assert.That(fixture.Entities.GetInfo(path).ScheduledMessageCount).IsEqualTo(0);
        await Assert.That(fixture.Broker.GetEntity(path).CancelScheduled([2], transaction).Code).IsEqualTo(BrokerErrorCode.MessageNotFound);
        fixture.End(transaction, commits);
        await Assert.That(fixture.Entities.GetInfo(path).ScheduledMessageCount).IsEqualTo(commits ? 1 : 0);

        fixture.Advance(TimeSpan.FromMinutes(1));

        await Assert.That(TransactionFixture.Bodies(store)).IsEquivalentTo(commits ? (string[])["1", "2", "3"] : ["1", "2"], CollectionOrdering.Matching);
        await Assert.That(fixture.Entities.GetInfo(path).ScheduledMessageCount).IsEqualTo(0);
    }

    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    public async Task Committed_scheduled_message_can_be_cancelled_with_its_number(string path)
    {
        var fixture = new TransactionFixture();
        fixture.CreateQueue();
        fixture.Entities.Subscribe("topic", "sub");
        var transaction = fixture.Begin();
        var number = fixture.Send(
            path, transaction, options: new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddMinutes(1) });
        fixture.End(transaction, commits: true);

        await Assert.That(fixture.Broker.GetEntity(path).CancelScheduled([number]).IsSuccess).IsTrue();
        await Assert.That(fixture.Entities.GetInfo(path).ScheduledMessageCount).IsEqualTo(0);
    }

    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    public async Task Message_whose_scheduled_time_passes_before_the_commit_becomes_active_after_it(string path)
    {
        var fixture = new TransactionFixture();
        var store = path == "queue" ? fixture.CreateQueue() : fixture.Entities.Subscribe("topic", "sub");
        var transaction = fixture.Begin();
        fixture.Send(path, transaction, options: new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddSeconds(10) });

        fixture.Advance(TimeSpan.FromSeconds(20));
        await Assert.That(TransactionFixture.Bodies(store)).IsEmpty();
        fixture.End(transaction, commits: true);
        fixture.Advance(TimeSpan.Zero);

        await Assert.That(ForwardingFixture.Peek(store).Single().State).IsEqualTo(MessageState.Active);
    }

    [Test]
    [Arguments("queue", true)]
    [Arguments("queue", false)]
    [Arguments("topic", true)]
    [Arguments("topic", false)]
    public async Task Cancelled_message_stays_scheduled_until_the_commit(string path, bool commits)
    {
        var fixture = new TransactionFixture();
        fixture.CreateQueue();
        fixture.Entities.Subscribe("topic", "sub");
        var entity = fixture.Broker.GetEntity(path);
        var options = new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddMinutes(1) };
        var first = fixture.Send(path, null, options: options);
        var second = fixture.Send(path, null, options: options);
        var transaction = fixture.Begin();
        var used = fixture.Broker.Memory.UsedInBytes;

        // The same number twice counts once, as without a transaction.
        BrokerFixture.Require(entity.CancelScheduled([first, first], transaction));
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used + MemoryOverhead.GetPendingCancel(1));
        await Assert.That(entity.CancelScheduled([first], transaction).Code).IsEqualTo(BrokerErrorCode.MessageNotFound);
        await Assert.That(entity.CancelScheduled([second, 99], transaction).Code).IsEqualTo(BrokerErrorCode.MessageNotFound);
        await Assert.That(entity.CancelScheduled([], transaction).Code).IsEqualTo(BrokerErrorCode.InvalidArgument);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used + MemoryOverhead.GetPendingCancel(1));
        await Assert.That(fixture.Entities.GetInfo(path).ScheduledMessageCount).IsEqualTo(2);
        fixture.End(transaction, commits);

        await Assert.That(fixture.Entities.GetInfo(path).ScheduledMessageCount).IsEqualTo(commits ? 1 : 2);
        await Assert.That(entity.CancelScheduled([second]).IsSuccess).IsTrue();
    }

    [Test]
    [Arguments("queue", true)]
    [Arguments("queue", false)]
    [Arguments("topic", true)]
    [Arguments("topic", false)]
    public async Task Memory_budget_limits_how_many_transactions_cancel_a_message(string path, bool commits)
    {
        const int Limit = 10_000;
        var fixture = new TransactionFixture(memoryBudgetInBytes: Limit);
        fixture.CreateQueue();
        fixture.Entities.Subscribe("topic", "sub");
        var entity = fixture.Broker.GetEntity(path);
        var number = fixture.Send(
            path, null, options: new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddMinutes(1) });
        var used = fixture.Broker.Memory.UsedInBytes;

        // Each one takes at least a byte, so one of them must be refused.
        var transactions = new List<IBrokerTransaction>();
        var error = default(BrokerError);
        while (error.IsSuccess && transactions.Count < Limit)
        {
            transactions.Add(fixture.Begin());
            error = entity.CancelScheduled([number], transactions[^1]);
        }

        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);

        // The refused operation is not part of its transaction, which can still be used.
        fixture.End(transactions[^1], commits: true);
        await Assert.That(fixture.Entities.GetInfo(path).ScheduledMessageCount).IsEqualTo(1);
        fixture.End(transactions[0], commits);
        foreach (var transaction in transactions[1..^1])
        {
            await Assert.That(fixture.Commit(transaction)).IsEqualTo(
                commits || transaction != transactions[1] ? BrokerErrorCode.TransactionRolledBack : BrokerErrorCode.None);
        }

        await Assert.That(fixture.Entities.GetInfo(path).ScheduledMessageCount).IsEqualTo(0);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsLessThan(used);
    }

    [Test]
    public async Task Commit_fails_as_a_whole_when_a_cancelled_message_has_become_active()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var number = fixture.Send(
            "queue", null, "scheduled", new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddMinutes(1) });
        var transaction = fixture.Begin();
        fixture.Send("queue", transaction, "sent");
        BrokerFixture.Require(queue.CancelScheduled([number], transaction));
        fixture.Advance(TimeSpan.FromMinutes(1));

        var error = fixture.Transactions.Discharge(transaction, fail: false);

        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.TransactionRolledBack);
        await Assert.That(error.Detail!).Contains("has become active");
        await Assert.That(TransactionFixture.Bodies(queue)).IsEquivalentTo(["scheduled"]);
        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.TransactionUnknown);
    }

    [Test]
    [Arguments("queue", true)]
    [Arguments("queue", false)]
    [Arguments("topic", true)]
    [Arguments("topic", false)]
    public async Task Entity_that_is_deleted_or_disabled_before_the_commit_rolls_it_back(string path, bool isDeleted)
    {
        var fixture = new TransactionFixture();
        fixture.CreateQueue();
        var subscription = fixture.Entities.Subscribe("topic", "sub");
        var store = path == "queue" ? fixture.Entities.Get("queue") : subscription;
        var locked = fixture.SendAndLock(store, path);
        var transaction = fixture.Begin();
        fixture.Send(path, transaction);
        await Assert.That(TransactionFixture.Settle(store, locked, transaction)).IsEqualTo(BrokerErrorCode.None);
        Change(isDeleted ? null : "Disabled");

        var error = fixture.Transactions.Discharge(transaction, fail: false);

        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.TransactionRolledBack);
        await Assert.That(error.Detail!).StartsWith("The transaction was rolled back. ");
        if (isDeleted)
        {
            await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
            return;
        }

        Change("Active");
        await Assert.That(TransactionFixture.Bodies(store).Length).IsEqualTo(1);
        await Assert.That(TransactionFixture.Settle(store, locked, null)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);

        void Change(string? status) => BrokerFixture.Require((path, status) switch
        {
            ("queue", null) => fixture.Namespace.DeleteQueue(path),
            ("topic", null) => fixture.Namespace.DeleteTopic(path),
            ("queue", _) => fixture.Namespace.UpdateQueue(new QueueDescription(path) { Status = status }).Error,
            _ => fixture.Namespace.UpdateTopic(new TopicDescription(path) { Status = status }).Error,
        });
    }

    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    public async Task Duplicates_within_a_transaction_are_dropped(string path)
    {
        var fixture = CreateDetectors(out var stores);
        var store = stores[path];
        fixture.Send(path, null, "known", new SendOptions { MessageId = "known" });
        var transaction = fixture.Begin();

        fixture.Send(path, transaction, "1", new SendOptions { MessageId = "a" });
        fixture.Send(path, transaction, "2", new SendOptions { MessageId = "a" });
        fixture.Send(path, transaction, "3", new SendOptions { MessageId = "known" });
        BrokerFixture.Require(fixture.Broker.GetEntity(path).EnqueueBatch(
            [Item("4", "b"), Item("5", "b"), Item("6", "a"), Item("7", null)], new long[4], transaction));

        // Nobody else knows the ids yet, so this one is stored, and that of the transaction becomes the duplicate.
        fixture.Send(path, null, "other", new SendOptions { MessageId = "a" });
        fixture.End(transaction, commits: true);

        await Assert.That(TransactionFixture.Bodies(store)).IsEquivalentTo(["known", "other", "4", "7"], CollectionOrdering.Matching);
        fixture.Send(path, null, "again", new SendOptions { MessageId = "b" });
        await Assert.That(TransactionFixture.Bodies(store).Length).IsEqualTo(4);

        static EnqueueItem Item(string body, string? id) => new(TestMessages.CreateText(body), new SendOptions { MessageId = id });
    }

    [Test]
    [Arguments("queue", false)]
    [Arguments("queue", true)]
    [Arguments("topic", false)]
    [Arguments("topic", true)]
    public async Task Message_that_becomes_a_duplicate_before_the_commit_takes_no_memory(string path, bool isScheduled)
    {
        var (without, with) = (CreateDetectors(out _), CreateDetectors(out _));
        var transaction = with.Begin();
        with.Send(path, transaction, options: new SendOptions
        {
            MessageId = "a", ScheduledEnqueueTime = isScheduled ? with.Broker.Clock.GetUtcNow().AddMinutes(1) : null,
        });
        foreach (var fixture in new[] { without, with })
        {
            fixture.Send(path, null, options: new SendOptions { MessageId = "a" });
        }

        with.End(transaction, commits: true);

        await Assert.That(with.Broker.Memory.UsedInBytes).IsEqualTo(without.Broker.Memory.UsedInBytes);
    }

    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    public async Task Rollback_forgets_the_message_ids(string path)
    {
        var fixture = CreateDetectors(out var stores);
        var used = fixture.Broker.Memory.UsedInBytes;
        var transaction = fixture.Begin();
        fixture.Send(path, transaction, "1", new SendOptions { MessageId = "a" });
        fixture.End(transaction, commits: false);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);

        fixture.Send(path, null, "2", new SendOptions { MessageId = "a" });

        await Assert.That(TransactionFixture.Bodies(stores[path])).IsEquivalentTo(["2"]);
    }

    [Test]
    public async Task Message_with_a_large_header_goes_to_the_dead_letter_subqueue_at_the_commit()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var used = fixture.Broker.Memory.UsedInBytes;
        var large = TestMessages.Create(applicationProperties: new byte[DeadLettering.MaxHeaderSize + 1]);
        var transaction = fixture.Begin();
        fixture.Send("queue", transaction, "1");
        BrokerFixture.Require(queue.Enqueue(large, default, transaction).Error);
        fixture.Send("queue", transaction, "3");
        await Assert.That(ForwardingFixture.Peek(queue.DeadLetterQueue!)).IsEmpty();

        fixture.End(transaction, commits: true);

        await Assert.That(ForwardingFixture.Peek(queue).Numbers()).IsEquivalentTo([1L, 3]);
        var dead = ForwardingFixture.Peek(queue.DeadLetterQueue!).Single();
        await Assert.That(dead.EnqueuedSequenceNumber).IsEqualTo(2);
        await Assert.That(fixture.Entities.GetReason(dead).Reason).IsEqualTo(DeadLettering.HeaderSizeExceeded);
        BrokerFixture.Require(queue.DeleteMessages(10, DateTimeOffset.MaxValue, null).Error);
        BrokerFixture.Require(queue.DeadLetterQueue!.DeleteMessages(10, DateTimeOffset.MaxValue, null).Error);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
    }

    [Test]
    public async Task Time_to_live_starts_at_the_commit()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var transaction = fixture.Begin();
        fixture.Send("queue", transaction, options: new SendOptions { TimeToLive = TimeSpan.FromSeconds(10) });
        fixture.Advance(TimeSpan.FromSeconds(30));

        fixture.End(transaction, commits: true);

        await Assert.That(ForwardingFixture.Peek(queue).Single().ExpiresAt).IsEqualTo(fixture.Broker.Clock.GetUtcNow().AddSeconds(10));
    }

    [Test]
    public async Task Ended_transaction_keeps_no_message()
    {
        var fixture = new TransactionFixture();
        fixture.CreateQueue();
        var transaction = fixture.Begin();
        var message = Send(fixture, transaction);

        fixture.End(transaction, commits: false);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        await Assert.That(message.TryGetTarget(out _)).IsFalse();
        GC.KeepAlive(transaction);
        GC.KeepAlive(fixture);

        [MethodImpl(MethodImplOptions.NoInlining)]
        static WeakReference<EncodedMessage> Send(TransactionFixture fixture, IBrokerTransaction transaction)
        {
            var message = TestMessages.CreateText();
            BrokerFixture.Require(fixture.Broker.GetEntity().Enqueue(message, default, transaction).Error);

            return new WeakReference<EncodedMessage>(message);
        }
    }

    [Test]
    public async Task Close_rolls_back_and_stops_the_timer()
    {
        var fixture = new TransactionFixture();
        fixture.CreateQueue();
        var transaction = fixture.Begin();
        fixture.Send("queue", transaction);

        fixture.Broker.Broker.Close();

        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.TransactionUnknown);
        await Assert.That(fixture.Transactions.Counts).IsEqualTo((0, 0));
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
        await Assert.That(fixture.Broker.Timers.Created.Any(timer => timer.IsSet)).IsFalse();
    }

    [Test]
    public async Task Owner_has_a_limit_of_active_transactions()
    {
        // They have no operations, so no time-out ends them.
        var fixture = new TransactionFixture();
        var first = fixture.Begin();
        for (var i = 1; i < TransactionManager.MaxActive; i++)
        {
            fixture.Begin();
        }

        var refused = fixture.Transactions.Begin(fixture.Owner);

        await Assert.That(refused.Error.Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(fixture.Transactions.Counts).IsEqualTo((TransactionManager.MaxActive, 0));
        await Assert.That(fixture.Transactions.Begin(new object()).IsSuccess).IsTrue();

        fixture.End(first, commits: false);
        await Assert.That(fixture.Transactions.Begin(fixture.Owner).IsSuccess).IsTrue();
        await Assert.That(fixture.Transactions.Begin(fixture.Owner).IsSuccess).IsFalse();

        fixture.Transactions.RollbackAll(fixture.Owner);
        await Assert.That(fixture.Transactions.Begin(fixture.Owner).IsSuccess).IsTrue();
    }

    [Test]
    public async Task Message_can_be_completed_in_a_transaction_when_the_memory_budget_is_used()
    {
        var fixture = new TransactionFixture(memoryBudgetInBytes: 10_000);
        var queue = fixture.CreateQueue();
        var locked = fixture.SendAndLock(queue);
        while (queue.Enqueue(TestMessages.CreateText(), default).Error.IsSuccess)
        {
        }

        var transaction = fixture.Begin();

        await Assert.That(TransactionFixture.Settle(queue, locked, transaction)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.None);
    }

    [Test]
    public async Task Transaction_that_begins_after_close_has_ended()
    {
        var fixture = new TransactionFixture();
        fixture.Broker.Broker.Close();

        var transaction = fixture.Begin();

        await Assert.That(fixture.Transactions.Counts).IsEqualTo((0, 0));
        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.TransactionUnknown);
    }

    private static TransactionFixture CreateDetectors(out Dictionary<string, MessageEntity> stores)
    {
        var fixture = new TransactionFixture();
        stores = new Dictionary<string, MessageEntity>
        {
            ["queue"] = fixture.CreateQueue(change: queue => queue with { RequiresDuplicateDetection = true }),
        };
        BrokerFixture.Require(fixture.Namespace.CreateTopic(new TopicDescription("topic") { RequiresDuplicateDetection = true }));
        stores["topic"] = fixture.Entities.Subscribe("topic", "sub");

        return fixture;
    }
}
