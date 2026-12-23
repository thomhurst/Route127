using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <summary>The limit of two minutes: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-transactions</summary>
public class TransactionTimeoutTests
{
    private static readonly TimeSpan JustBefore = TransactionTimeLimit - TimeSpan.FromSeconds(1);

    private static TimeSpan TransactionTimeLimit => TimeSpan.FromMinutes(2);

    [Test]
    public async Task Transaction_can_commit_just_before_its_time_is_over()
    {
        var (fixture, queue, _, transaction) = Start();

        fixture.Advance(JustBefore);

        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(TransactionFixture.Bodies(queue)).IsEquivalentTo(["sent"]);
    }

    [Test]
    public async Task Transaction_is_rolled_back_at_its_time()
    {
        var (fixture, queue, locked, transaction) = Start();
        BrokerFixture.Require(queue.RenewLock(locked.LockToken).Error);
        fixture.Advance(JustBefore);
        BrokerFixture.Require(queue.RenewLock(locked.LockToken).Error);

        fixture.Advance(TimeSpan.FromSeconds(1));

        // The timer did it: nobody has used the transaction yet.
        await Assert.That(fixture.Transactions.Counts).IsEqualTo((0, 0));
        await Assert.That(TransactionFixture.Settle(queue, locked, null)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(TransactionFixture.Bodies(queue)).IsEmpty();
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
        await Assert.That(fixture.Transactions.Find(fixture.Owner, transaction.Id.Span).Error.Code).IsEqualTo(BrokerErrorCode.TransactionTimeout);
        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.TransactionTimeout);
        await Assert.That(queue.Enqueue(TestMessages.CreateText(), default, transaction).Error.Code).IsEqualTo(BrokerErrorCode.TransactionTimeout);
        await Assert.That(fixture.Transactions.Find(new object(), transaction.Id.Span).Error.Code).IsEqualTo(BrokerErrorCode.TransactionUnknown);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Time_starts_at_the_first_operation_even_if_that_fails(bool isRefused)
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var transaction = fixture.Begin();
        fixture.Advance(TimeSpan.FromMinutes(10));

        if (isRefused)
        {
            queue.Settle(Guid.NewGuid(), new Settlement(SettlementKind.Complete), transaction);
        }
        else
        {
            fixture.Send("queue", transaction);
        }

        fixture.Advance(JustBefore);
        fixture.Send("queue", transaction);
        await Assert.That(fixture.Transactions.Find(fixture.Owner, transaction.Id.Span).IsSuccess).IsTrue();
        fixture.Advance(TimeSpan.FromSeconds(1));

        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.TransactionTimeout);
    }

    [Test]
    public async Task Time_starts_when_the_commit_is_refused_ahead()
    {
        var fixture = new TransactionFixture();
        var transaction = fixture.Begin();
        fixture.Advance(TimeSpan.FromMinutes(10));

        fixture.Transactions.RefuseCommit(transaction);
        fixture.Advance(JustBefore);
        await Assert.That(fixture.Transactions.Counts).IsEqualTo((1, 1));
        fixture.Advance(TimeSpan.FromSeconds(1));

        await Assert.That(fixture.Transactions.Counts).IsEqualTo((0, 0));
        await Assert.That(fixture.Commit(transaction)).IsEqualTo(BrokerErrorCode.TransactionTimeout);
    }

    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    public async Task Time_counts_when_the_timer_is_late(int use)
    {
        var clock = new SilentClock();
        var queue = EntityFixture.CreateQueue(clock, BrokerFixture.CreateRewriter());
        var transactions = new TransactionManager(clock);
        var transaction = BrokerFixture.Require(transactions.Begin(this));
        BrokerFixture.Require(queue.Enqueue(TestMessages.CreateText(), default, transaction).Error);
        clock.Now += TransactionTimeLimit;

        var error = use switch
        {
            0 => transactions.Discharge(transaction, fail: false),
            1 => transactions.Find(this, transaction.Id.Span).Error,
            _ => queue.Enqueue(TestMessages.CreateText(), default, transaction).Error,
        };

        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.TransactionTimeout);
        await Assert.That(transactions.Counts).IsEqualTo((0, 0));
        await Assert.That(queue.GetContent().Count).IsEqualTo(0);
        await Assert.That(transactions.Find(this, transaction.Id.Span).Error.Code).IsEqualTo(BrokerErrorCode.TransactionTimeout);
    }

    [Test]
    public async Task Each_transaction_ends_at_its_own_time()
    {
        var fixture = new TransactionFixture();
        fixture.CreateQueue();
        var first = fixture.Begin();
        var second = fixture.Begin();
        fixture.Send("queue", second);
        fixture.Advance(TimeSpan.FromMinutes(1));
        fixture.Send("queue", first);

        fixture.Advance(TimeSpan.FromMinutes(1));
        await Assert.That(fixture.Transactions.Counts).IsEqualTo((1, 1));
        await Assert.That(fixture.Commit(second)).IsEqualTo(BrokerErrorCode.TransactionTimeout);
        fixture.Advance(TimeSpan.FromMinutes(1));

        await Assert.That(fixture.Commit(first)).IsEqualTo(BrokerErrorCode.TransactionTimeout);
        await Assert.That(fixture.Transactions.Counts).IsEqualTo((0, 0));
        await Assert.That(fixture.Broker.Timers.Created.Any(timer => timer.IsSet)).IsFalse();
    }

    [Test]
    public async Task Transactions_end_in_time_when_their_first_operations_register_out_of_order()
    {
        // An operation reads the time before it prepares its messages, so one that starts later can register first.
        var fixture = new TransactionFixture();
        var now = fixture.Broker.Clock.GetUtcNow().UtcTicks;
        var group = new object();
        foreach (var secondsAgo in new[] { 10, 30, 0, 20 })
        {
            BrokerTransaction.Enter(fixture.Begin(), group, messages: 0, now - TimeSpan.FromSeconds(secondsAgo).Ticks).Dispose();
        }

        fixture.Advance(TransactionTimeLimit - TimeSpan.FromSeconds(31));
        await Assert.That(fixture.Transactions.Counts).IsEqualTo((4, 4));

        // At 30, 20, 10 and 0 seconds before the limit. Nobody uses the transactions, so only the timer can end them.
        fixture.Advance(TimeSpan.FromSeconds(1));
        for (var left = 3; left > 0; left--)
        {
            await Assert.That(fixture.Transactions.Counts).IsEqualTo((left, left));
            fixture.Advance(TimeSpan.FromSeconds(10));
        }

        await Assert.That(fixture.Transactions.Counts).IsEqualTo((0, 0));
    }

    [Test]
    public async Task Time_out_is_remembered_for_five_minutes_and_a_thousand_transactions()
    {
        var fixture = new TransactionFixture();
        fixture.CreateQueue();
        var transactions = Enumerable.Range(0, TransactionManager.MaxRememberedIds + 1).Select(_ => fixture.Begin()).ToArray();
        foreach (var transaction in transactions)
        {
            fixture.Send("queue", transaction);
        }

        fixture.Advance(TransactionTimeLimit);
        await Assert.That(Find(transactions[0])).IsEqualTo(BrokerErrorCode.TransactionUnknown);
        await Assert.That(Find(transactions[1])).IsEqualTo(BrokerErrorCode.TransactionTimeout);
        await Assert.That(Find(transactions[^1])).IsEqualTo(BrokerErrorCode.TransactionTimeout);

        fixture.Advance(TimeSpan.FromMinutes(5) - TimeSpan.FromSeconds(1));
        await Assert.That(Find(transactions[^1])).IsEqualTo(BrokerErrorCode.TransactionTimeout);
        fixture.Advance(TimeSpan.FromSeconds(1));
        await Assert.That(Find(transactions[^1])).IsEqualTo(BrokerErrorCode.TransactionUnknown);

        BrokerErrorCode Find(IBrokerTransaction transaction) => fixture.Transactions.Find(fixture.Owner, transaction.Id.Span).Error.Code;
    }

    [Test]
    public async Task Time_out_and_commit_at_the_same_moment_have_one_winner()
    {
        var committed = 0;
        for (var round = 0; round < 500; round++)
        {
            var clock = new RacingClock();
            var queue = EntityFixture.CreateQueue(clock, BrokerFixture.CreateRewriter());
            var transactions = new TransactionManager(clock);
            var transaction = BrokerFixture.Require(transactions.Begin(this));
            BrokerFixture.Require(queue.Enqueue(TestMessages.CreateText(), default, transaction).Error);
            using var start = new Barrier(2);

            var timeOut = Task.Run(() =>
            {
                start.SignalAndWait();
                clock.Ring(TransactionTimeLimit);
            });
            var commit = Task.Run(() =>
            {
                start.SignalAndWait();
                return transactions.Discharge(transaction, fail: false).Code;
            });
            await timeOut;
            var code = await commit;

            // Stored exactly when the client learned so.
            await Assert.That(code is BrokerErrorCode.None or BrokerErrorCode.TransactionTimeout).IsTrue();
            await Assert.That(queue.GetContent().Count).IsEqualTo(code == BrokerErrorCode.None ? 1 : 0);
            await Assert.That(transactions.Counts).IsEqualTo((0, 0));
            committed += code == BrokerErrorCode.None ? 1 : 0;
        }

        // For the output of the test: both orders should occur, but nothing guarantees it.
        Console.WriteLine($"{committed} of 500 committed.");
    }

    private static (TransactionFixture Fixture, MessageEntity Queue, OutgoingDelivery Locked, IBrokerTransaction Transaction) Start()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue(change: queue => queue with { LockDuration = TimeSpan.FromMinutes(5) });
        var locked = fixture.SendAndLock(queue);
        var transaction = fixture.Begin();
        fixture.Send("queue", transaction, "sent");
        TransactionFixture.Settle(queue, locked, transaction);

        return (fixture, queue, locked, transaction);
    }

    /// <summary>A clock whose timers ring when the test says so, on its thread.</summary>
    private sealed class RacingClock : TimeProvider
    {
        private readonly List<Action> _callbacks = [];
        private long _ticks = new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero).UtcTicks;

        public override DateTimeOffset GetUtcNow() => new(Interlocked.Read(ref _ticks), TimeSpan.Zero);

        public void Ring(TimeSpan advance)
        {
            Interlocked.Add(ref _ticks, advance.Ticks);
            Action[] callbacks;
            lock (_callbacks)
            {
                callbacks = [.. _callbacks];
            }

            foreach (var callback in callbacks)
            {
                callback();
            }
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            lock (_callbacks)
            {
                _callbacks.Add(() => callback(state));
            }

            return new SilentClock().CreateTimer(callback, state, dueTime, period);
        }
    }
}
