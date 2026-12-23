using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

public class TransactionConcurrencyTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromMinutes(1);

    [Test]
    public async Task Readers_see_a_commit_as_one_step()
    {
        const int Rounds = 300;
        const int Sent = 10;
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        using var stop = new CancellationTokenSource();
        var started = new[] { CreateSignal(), CreateSignal() };

        // Each round replaces one message by ten and then takes nine away, so the counts between two rounds are known.
        fixture.Send("queue", null);
        var readers = Enumerable.Range(0, 2).Select(reader => Task.Run(() =>
        {
            var destination = new OutgoingDelivery[100];
            while (!stop.IsCancellationRequested)
            {
                var count = reader == 0
                    ? queue.Peek(0, null, destination).Value
                    : (int)queue.GetRuntimeInfo()!.Value.ActiveMessageCount;
                if (count is not (1 or Sent))
                {
                    throw new InvalidOperationException($"A reader saw {count} messages.");
                }

                started[reader].TrySetResult();
            }
        })).ToArray();

        try
        {
            // Otherwise a busy thread pool can start the readers after the last round.
            await Task.WhenAll(started.Select(signal => signal.Task)).WaitAsync(Limit);
            for (var round = 0; round < Rounds; round++)
            {
                var locked = TransactionFixture.Lock(queue).Single();
                var growing = fixture.Begin();
                BrokerFixture.Require(queue.Settle(locked.LockToken, new Settlement(SettlementKind.Complete), growing));
                for (var i = 0; i < Sent; i++)
                {
                    fixture.Send("queue", growing);
                }

                fixture.End(growing, commits: true);

                var shrinking = fixture.Begin();
                foreach (var delivery in TransactionFixture.Lock(queue, Sent - 1))
                {
                    BrokerFixture.Require(queue.Settle(delivery.LockToken, new Settlement(SettlementKind.Complete), shrinking));
                }

                fixture.End(shrinking, commits: true);
            }
        }
        finally
        {
            await stop.CancelAsync();
            await Task.WhenAll(readers).WaitAsync(Limit);
        }

        await Assert.That(queue.GetContent().Count).IsEqualTo(1);
    }

    [Test]
    public async Task Transactions_on_several_entities_in_any_order_neither_deadlock_nor_lose_messages()
    {
        const int Threads = 8;
        const int Rounds = 400;
        var fixture = new TransactionFixture(runForwarders: true);
        var target = fixture.CreateQueue("target");
        var queues = new[] { fixture.CreateQueue("a"), fixture.CreateQueue("b") };
        var first = fixture.Entities.Subscribe("topic", "first");
        var second = fixture.Entities.Subscribe("topic", "second");
        var stores = new[] { queues[0], queues[0].DeadLetterQueue!, queues[1], first, first.DeadLetterQueue!, second };
        var viaTotal = 0;
        var expected = new int[3];

        await Task.WhenAll(Enumerable.Range(0, Threads).Select(thread => Task.Run(() =>
        {
            for (var round = 0; round < Rounds; round++)
            {
                // Threads use the entities in opposite orders, and each kind of end in turn.
                var group = (thread % 2 == 0 ? round : Rounds - round) % 3;
                var commits = (round + thread) % 4 != 0;
                var path = group == 2 ? "topic" : queues[group].Path;
                var transaction = fixture.Begin();
                var settled = new List<(MessageEntity Store, Guid Token)>();
                fixture.Send(path, transaction);
                fixture.SendVia(path, "target", transaction);
                foreach (var store in Order(group, thread % 2 == 0))
                {
                    // Only moves messages, so that the totals stay known.
                    var kind = (round % 3) switch
                    {
                        0 => SettlementKind.Release,
                        1 when store.DeadLetterQueue is not null => SettlementKind.DeadLetter,
                        _ => SettlementKind.Abandon,
                    };
                    foreach (var delivery in TransactionFixture.Lock(store))
                    {
                        BrokerFixture.Require(store.Settle(delivery.LockToken, new Settlement(kind), transaction));
                        settled.Add((store, delivery.LockToken));
                    }
                }

                fixture.End(transaction, commits);
                if (commits)
                {
                    Interlocked.Increment(ref expected[group]);
                    Interlocked.Increment(ref viaTotal);
                    continue;
                }

                // After a rollback, this thread has the locks again.
                foreach (var (store, token) in settled)
                {
                    BrokerFixture.Require(store.Settle(token, new Settlement(SettlementKind.Release)));
                }
            }
        }))).WaitAsync(Limit);

        await WaitUntilAsync(() => target.GetContent().Count == viaTotal);
        await Assert.That(Count(queues[0])).IsEqualTo(expected[0]);
        await Assert.That(Count(queues[1])).IsEqualTo(expected[1]);
        await Assert.That(Count(first)).IsEqualTo(expected[2]);
        await Assert.That(Count(second)).IsEqualTo(expected[2]);
        await Assert.That(stores.Sum(store => store.LockCounts.Locks)).IsEqualTo(0);
        await Assert.That(fixture.Transactions.Counts).IsEqualTo((0, 0));

        foreach (var path in (string[])["target", "a", "b"])
        {
            BrokerFixture.Require(fixture.Namespace.DeleteQueue(path));
        }

        BrokerFixture.Require(fixture.Namespace.DeleteTopic("topic"));
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);

        IEnumerable<MessageEntity> Order(int group, bool ascending)
        {
            MessageEntity[] members = group == 2 ? [first, first.DeadLetterQueue!, second] : [queues[group], queues[group].DeadLetterQueue!];

            return ascending ? members : members.Reverse();
        }

        static long Count(MessageEntity entity) => entity.GetContent().Count + entity.DeadLetterQueue!.GetContent().Count;
    }

    [Test]
    public async Task End_of_the_owner_during_operations_leaves_nothing_behind()
    {
        const int Rounds = 500;
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var message = TestMessages.CreateText();
        for (var round = 0; round < Rounds; round++)
        {
            var owner = new object();
            var transaction = fixture.Transactions.Begin(owner);
            using var start = new Barrier(2);
            await Task.WhenAll(
                Task.Run(() =>
                {
                    start.SignalAndWait();
                    for (var i = 0; i < 5; i++)
                    {
                        queue.Enqueue(message, default, transaction);
                    }
                }),
                Task.Run(() =>
                {
                    start.SignalAndWait();
                    fixture.Transactions.RollbackAll(owner);
                }));
        }

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
        await Assert.That(fixture.Transactions.Counts).IsEqualTo((0, 0));
    }

    private static TaskCompletionSource CreateSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var limit = new CancellationTokenSource(Limit);
        while (!condition())
        {
            limit.Token.ThrowIfCancellationRequested();
            await Task.Yield();
        }
    }
}
