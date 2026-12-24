using System.Buffers;
using System.Security.Cryptography;
using Route127.Testing;
using Route127.Tests.Shared;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <summary>
/// Messages whose body is in chunks. Each scenario runs four times: with such messages, with such messages that have just arrived from
/// a client, with the same ones in one block, and with ones that have no body. All but the last must look the same to clients, except
/// that a large message counts twice towards the size of a queue, and once more for each copy in a topic. And
/// the first two must cost what the last costs, and the chunks once for each message that is still somewhere.
/// </summary>
public class LargeMessageTests
{
    private const int HeadLength = 100;
    private const int BodyLength = 3000;
    private const string Queue = "queue";
    private const string Target = "target";
    private const string Topic = "topic";
    private const string DeadLetters = "queue/$DeadLetterQueue";

    private static readonly TimeSpan Hour = TimeSpan.FromHours(1);

    private static readonly Dictionary<string, Action<Scenario>> Scenarios = new()
    {
        ["complete"] = run =>
        {
            run.Fixture.CreateQueue();
            run.Send(Queue);
            run.Check(1);
            run.Settle(Queue, SettlementKind.Abandon);
            run.Check(1);
            run.Settle(Queue, SettlementKind.Complete);
            run.Check(0);
        },
        ["receive and delete"] = run =>
        {
            run.Fixture.CreateQueue();
            run.Send(Queue);
            run.Send(Queue);
            run.Check(2);
            run.Receive(Queue);
            run.Check(1);
            run.Receive(Queue);
            run.Check(0);
        },
        ["changed by a settlement"] = run =>
        {
            run.Fixture.CreateQueue();
            run.Send(Queue);
            run.Settle(Queue, SettlementKind.Abandon, "a");
            run.Check(1);
            run.Settle(Queue, SettlementKind.Defer, "b");
            run.Check(1);
            run.ReceiveDeferred(Queue, 1);
            run.Check(0);
        },
        ["dead-lettered"] = run =>
        {
            run.Fixture.CreateQueue();
            run.Send(Queue);
            run.Settle(Queue, SettlementKind.DeadLetter);
            run.Check(1);
            run.Settle(DeadLetters, SettlementKind.Complete);
            run.Check(0);
        },
        ["dead-lettered and forwarded"] = run =>
        {
            run.Fixture.CreateQueue(Target);
            run.Fixture.CreateQueue(change: queue => queue with { ForwardDeadLetteredMessagesTo = Target });
            run.Send(Queue);
            run.Settle(Queue, SettlementKind.DeadLetter);
            run.Check(1);
            run.Forward();
            run.Check(1);
            run.Receive(Target);
            run.Check(0);
        },
        ["scheduled"] = run =>
        {
            run.Fixture.CreateQueue();
            run.Send(Queue, new SendOptions { ScheduledEnqueueTime = run.Now + Hour });
            run.Send(Queue, new SendOptions { ScheduledEnqueueTime = run.Now + Hour });
            run.Check(2);
            BrokerFixture.Require(run.Get(Queue).CancelScheduled([1]));
            run.Check(1);
            run.Fixture.Advance(Hour);
            run.Check(1);
            run.Receive(Queue);
            run.Check(0);
        },
        ["expired"] = run =>
        {
            run.Fixture.CreateQueue();

            // Without a receiver, nothing removes an expired message.
            BrokerFixture.Receive(run.Get(Queue), credit: 0);
            run.Send(Queue, new SendOptions { TimeToLive = Hour });
            run.Check(1);
            run.Fixture.Advance(2 * Hour);
            run.Check(0);
        },
        ["expired and dead-lettered"] = run =>
        {
            run.Fixture.CreateQueue(change: queue => queue with { DeadLetteringOnMessageExpiration = true });

            // Without a receiver, nothing removes an expired message.
            BrokerFixture.Receive(run.Get(Queue), credit: 0);
            run.Send(Queue, new SendOptions { TimeToLive = Hour });
            run.Fixture.Advance(2 * Hour);
            run.Check(1);
            run.Receive(DeadLetters);
            run.Check(0);
        },
        ["session"] = run =>
        {
            run.Fixture.CreateQueue(change: queue => queue with { RequiresSession = true });
            run.Send(Queue, new SendOptions { SessionId = "session" });
            run.Check(1);
            BrokerFixture.Require(run.Get(Queue).DeleteMessages(10, DateTimeOffset.MaxValue, "session").Error);
            run.Check(0);
        },
        ["forwarded"] = run =>
        {
            run.Fixture.CreateQueue(Target);
            run.Fixture.CreateQueue(change: queue => queue with { ForwardTo = Target });
            run.Send(Queue);
            run.Send(Queue);
            run.Check(2);
            run.Forward();
            run.Check(2);
            run.Receive(Target);
            run.Receive(Target);
            run.Check(0);
        },
        ["forwarded to a queue that is gone"] = run =>
        {
            run.Fixture.CreateQueue(Target);
            run.Fixture.CreateQueue(change: queue => queue with { ForwardTo = Target });
            run.Send(Queue);
            BrokerFixture.Require(run.Fixture.Namespace.DeleteQueue(Target));
            run.Forward();
            run.Check(1);
            run.Receive("queue/$Transfer/$DeadLetterQueue");
            run.Check(0);
        },
        ["forwarded as a duplicate"] = run =>
        {
            run.Fixture.CreateQueue(Target, queue => queue with { RequiresDuplicateDetection = true });
            run.Fixture.CreateQueue(change: queue => queue with { ForwardTo = Target });
            run.Send(Queue, new SendOptions { MessageId = "id" });
            run.Send(Queue, new SendOptions { MessageId = "id" });
            run.Check(2);
            run.Forward();
            run.Check(1);
            run.Receive(Target);
            run.Check(0);
        },
        ["forwarded to a topic and from there"] = run =>
        {
            run.Fixture.CreateQueue(Target);
            run.Subscribe("plain");
            run.Subscribe("changed", "set a");
            run.Fixture.Entities.Subscribe(Topic, "forwarding", Target);
            run.Fixture.CreateQueue(change: queue => queue with { ForwardTo = Topic });
            run.Send(Queue);
            run.Check(1);
            run.Forward();
            run.Check(1);
            run.Receive(Sub("changed"));
            run.Receive(Sub("plain"));
            run.Check(1);
            run.Receive(Target);
            run.Check(0);
        },
        ["topic without copies"] = run =>
        {
            run.Fixture.Broker.CreateTopic();
            run.Send(Topic);
            run.Check(0);
            run.Subscribe("none", "none");
            run.Send(Topic);
            run.Check(0);
        },
        ["topic with one message for all"] = run =>
        {
            run.Subscribe("first");
            run.Subscribe("second");
            run.Send(Topic);
            run.Check(1);
            run.Receive(Sub("first"));
            run.Check(1);
            run.Settle(Sub("second"), SettlementKind.DeadLetter);
            run.Check(1);
            run.Receive(Sub("second") + "/$DeadLetterQueue");
            run.Check(0);
        },
        ["topic with changed copies"] = run =>
        {
            run.Subscribe("changed", "set a");
            run.Subscribe("both", "set a", "set b");
            run.Subscribe("plain");
            run.Send(Topic);
            run.Check(1);
            run.Receive(Sub("plain"));
            run.Receive(Sub("changed"));
            run.Receive(Sub("both"));
            run.Check(1);
            run.Receive(Sub("both"));
            run.Check(0);
        },
        ["topic with only changed copies"] = run =>
        {
            run.Subscribe("first", "set a");
            run.Subscribe("second", "set b");
            run.Send(Topic);
            run.Check(1);
            run.Receive(Sub("first"));
            run.Receive(Sub("second"));
            run.Check(0);
        },
        ["topic whose rule fails"] = run =>
        {
            run.Subscribe("failing", "fail");
            run.Subscribe("changed", "set a");
            run.Send(Topic);
            run.Check(1);
            run.Receive(Sub("changed"));
            run.Receive(Sub("failing") + "/$DeadLetterQueue");
            run.Check(0);
        },
        ["topic and its deletion"] = run =>
        {
            run.Subscribe("first");
            run.Subscribe("second", "set a");
            run.Send(Topic);
            run.Send(Topic, new SendOptions { ScheduledEnqueueTime = run.Now + Hour });
            run.Check(2);
            BrokerFixture.Require(run.Fixture.Namespace.DeleteSubscription(Topic, "first"));
            run.Check(2);
            BrokerFixture.Require(run.Fixture.Namespace.DeleteTopic(Topic));
            run.Check(0);
        },
        ["scheduled in a topic"] = run =>
        {
            run.Subscribe("plain");
            run.Subscribe("changed", "set a");
            for (var i = 0; i < 3; i++)
            {
                run.Send(Topic, new SendOptions { ScheduledEnqueueTime = run.Now + Hour });
            }

            run.Check(3);
            BrokerFixture.Require(run.Get(Topic).CancelScheduled([2]));
            run.Check(2);
            run.Fixture.Advance(Hour);
            run.Check(2);
            run.Receive(Sub("plain"));
            run.Receive(Sub("plain"));
            run.Check(2);
            run.Receive(Sub("changed"));
            run.Check(1);
            run.Receive(Sub("changed"));
            run.Check(0);
        },
        ["scheduled in a topic without copies"] = run =>
        {
            run.Subscribe("none", "none");
            run.Send(Topic, new SendOptions { ScheduledEnqueueTime = run.Now + Hour });
            run.Check(1);
            run.Fixture.Advance(Hour);
            run.Check(0);
        },
        ["duplicates"] = run =>
        {
            run.Fixture.CreateQueue(change: queue => queue with { RequiresDuplicateDetection = true });
            BrokerFixture.Require(run.Fixture.Namespace.CreateTopic(new TopicDescription(Topic) { RequiresDuplicateDetection = true }));
            run.Subscribe("plain");
            run.Subscribe("changed", "set a");
            var options = new SendOptions { MessageId = "id" };
            foreach (var path in (string[])[Queue, Topic])
            {
                run.Send(path, options);
                run.Send(path, options);
                BrokerFixture.Require(run.Get(path).EnqueueBatch(
                    [new EnqueueItem(run.Create(), options), new EnqueueItem(run.Create(), options with { MessageId = "2" })], new long[2]));
            }

            run.Check(4);
            foreach (var path in (string[])[Queue, Sub("plain"), Sub("changed")])
            {
                run.Receive(path);
                run.Receive(path);
            }

            run.Check(0);
        },
        ["batch"] = run =>
        {
            run.Fixture.CreateQueue();
            run.Subscribe("plain");
            run.Subscribe("changed", "set a");
            var later = new SendOptions { ScheduledEnqueueTime = run.Now + Hour };
            foreach (var path in (string[])[Queue, Topic])
            {
                BrokerFixture.Require(run.Get(path).EnqueueBatch(
                    [new EnqueueItem(run.Create(), default), new EnqueueItem(run.Create(), later), new EnqueueItem(run.Create(), default)],
                    new long[3]));
            }

            run.Check(6);
            run.Fixture.Advance(Hour);
            run.Check(6);
            run.DeleteAll(Queue, Sub("plain"));
            run.Check(3);
            run.DeleteAll(Sub("changed"));
            run.Check(0);
        },
        ["same message twice"] = run =>
        {
            run.Fixture.CreateQueue();
            run.Subscribe("changed", "set a");
            IMessageEntity[] entities = [run.Get(Queue), run.Get(Topic)];
            var message = run.Create();
            foreach (var entity in entities)
            {
                BrokerFixture.Require(entity.EnqueueBatch(
                    [new EnqueueItem(message, default), new EnqueueItem(message, default)], new long[2]));
            }

            run.Check(1);
            run.DeleteAll(Queue);
            run.Check(1);
            run.Receive(Sub("changed"));
            run.Check(1);
            run.Receive(Sub("changed"));
            run.Check(0);
        },
        ["refused"] = run =>
        {
            run.Fixture.CreateQueue();
            run.Subscribe("plain");
            run.Subscribe("changed", "set a");
            run.Check(0);

            // Nothing fits any more.
            run.Fixture.Broker.Memory.Add(Scenario.MemoryLimit);
            var later = new SendOptions { ScheduledEnqueueTime = run.Now + Hour };
            foreach (var path in (string[])[Queue, Topic])
            {
                foreach (var options in (SendOptions[])[default, later])
                {
                    run.Refuse(run.Get(path).Enqueue(run.Create(), options).Error);
                    run.Refuse(run.Get(path).EnqueueBatch([new EnqueueItem(run.Create(), options)], new long[1]));
                }
            }

            run.Fixture.Broker.Memory.Release(Scenario.MemoryLimit);
            run.Check(0);
        },
    };

    private static readonly Dictionary<string, Action<Scenario, bool>> Transactions = new()
    {
        ["sends"] = (run, commits) =>
        {
            run.Fixture.CreateQueue();
            run.Subscribe("plain");
            run.Subscribe("changed", "set a");
            var later = new SendOptions { ScheduledEnqueueTime = run.Now + Hour };
            foreach (var path in (string[])[Queue, Topic])
            {
                var transaction = run.Begin();
                run.Send(path, default, transaction);
                run.Send(path, later, transaction);
                BrokerFixture.Require(run.Get(path).EnqueueBatch(
                    [new EnqueueItem(run.Create(), default), new EnqueueItem(run.Create(), later)], new long[2], transaction));
            }

            run.Check(8);
            run.End(commits);
            run.Check(commits ? 8 : 0);
            run.Fixture.Advance(Hour);
            run.Check(commits ? 8 : 0);
            run.DeleteAll(Queue, Sub("plain"));
            run.Check(commits ? 4 : 0);
            run.DeleteAll(Sub("changed"));
            run.Check(0);
        },
        ["sends of duplicates"] = (run, commits) =>
        {
            run.Fixture.CreateQueue(change: queue => queue with { RequiresDuplicateDetection = true });
            BrokerFixture.Require(run.Fixture.Namespace.CreateTopic(new TopicDescription(Topic) { RequiresDuplicateDetection = true }));
            run.Subscribe("changed", "set a");
            var options = new SendOptions { MessageId = "id" };
            foreach (var path in (string[])[Queue, Topic])
            {
                var transaction = run.Begin();
                run.Send(path, options, transaction);
                run.Send(path, options);
            }

            run.End(commits);
            run.Check(2);
            run.DeleteAll(Queue, Sub("changed"));
            run.Check(0);
        },
        ["sends via another entity"] = (run, commits) =>
        {
            run.Fixture.CreateQueue(Target);
            run.Fixture.CreateQueue();
            run.Subscribe("plain");
            foreach (var path in (string[])[Queue, Topic])
            {
                var transaction = run.Begin();
                BrokerFixture.Require(run.Get(path).EnqueueTransfer(Target, run.Create(), default, transaction).Error);
                BrokerFixture.Require(run.Get(path).EnqueueTransferBatch(Target, [new EnqueueItem(run.Create(), default)], transaction));
            }

            run.Check(4);
            run.End(commits);
            run.Check(commits ? 4 : 0);
            run.Forward();
            run.Check(commits ? 4 : 0);
            run.DeleteAll(Target);
            run.Check(0);
        },
        ["transfers whose entity is deleted"] = (run, commits) =>
        {
            run.Fixture.CreateQueue(Target);
            run.Fixture.CreateQueue();
            var only = run.Fixture.Begin();
            BrokerFixture.Require(run.Get(Queue).EnqueueTransfer(Target, run.Create(), default, only).Error);
            run.Fixture.End(only, commits);
            BrokerFixture.Require(run.Fixture.Namespace.DeleteQueue(Queue));
            run.Check(0);
            run.Forward();
            run.Check(0);
        },
        ["settlements"] = (run, commits) =>
        {
            run.Fixture.CreateQueue();
            run.Subscribe("shared");
            run.Subscribe("other");
            foreach (var path in (string[])[Queue, Topic])
            {
                for (var i = 0; i < 4; i++)
                {
                    run.Send(path);
                }
            }

            run.Check(8);
            foreach (var path in (string[])[Queue, Sub("shared")])
            {
                var transaction = run.Begin();
                var entity = (MessageEntity)run.Get(path);
                SettlementKind[] kinds = [SettlementKind.Complete, SettlementKind.DeadLetter, SettlementKind.Defer, SettlementKind.Abandon];
                foreach (var (delivery, kind) in TransactionFixture.Lock(entity, 4).Zip(kinds))
                {
                    BrokerFixture.Require(entity.Settle(
                        delivery.LockToken, new Settlement(kind) { PropertiesToModify = kind == SettlementKind.Complete ? null : [Set("a")] },
                        transaction));
                }
            }

            run.Check(8);
            run.End(commits);

            // The other subscription has all four of the topic.
            run.Check(commits ? 7 : 8);
            run.DeleteAll(Sub("other"));
            run.Check(commits ? 6 : 8);
            foreach (var path in (string[])[Queue, Topic])
            {
                BrokerFixture.Require(
                    path == Queue ? run.Fixture.Namespace.DeleteQueue(path) : run.Fixture.Namespace.DeleteTopic(path));
            }

            run.Check(0);
        },
        ["cancellations"] = (run, commits) =>
        {
            run.Fixture.CreateQueue();
            run.Subscribe("plain");
            foreach (var path in (string[])[Queue, Topic])
            {
                run.Send(path, new SendOptions { ScheduledEnqueueTime = run.Now + Hour });
            }

            foreach (var path in (string[])[Queue, Topic])
            {
                var transaction = run.Begin();
                BrokerFixture.Require(run.Get(path).CancelScheduled([1], transaction));
            }

            run.Check(2);
            run.End(commits);
            run.Check(commits ? 0 : 2);
            run.Fixture.Advance(Hour);
            run.DeleteAll(Queue, Sub("plain"));
            run.Check(0);
        },
    };

    public static IEnumerable<string> GetScenarios() => Scenarios.Keys;

    public static IEnumerable<string> GetTransactions() => Transactions.Keys;

    [Test]
    [MethodDataSource(nameof(GetScenarios))]
    public Task Counts_chunks_once_and_looks_the_same_as_a_message_in_one_block(string scenario) =>
        CompareAsync(Scenarios[scenario], comparesReceived: scenario != "refused");

    [Test]
    [MethodDataSource(nameof(GetTransactions))]
    public async Task Counts_chunks_once_in_a_transaction(string scenario)
    {
        await CompareAsync(run => Transactions[scenario](run, true));
        await CompareAsync(run => Transactions[scenario](run, false));
    }

    [Test]
    public async Task A_message_that_does_not_fit_into_the_budget_with_its_chunks_is_refused()
    {
        var charged = TestMessages.CreateChunked(default, ChunkedContent.Split(new byte[BodyLength], 1000)).Content.ChargedBytes;
        var fixture = new BrokerFixture(memoryBudgetInBytes: charged);
        fixture.CreateQueue();
        fixture.CreateTopic();
        fixture.CreateSubscription();

        foreach (var path in (string[])[Queue, Topic])
        {
            var message = TestMessages.CreateChunked(default, ChunkedContent.Split(new byte[BodyLength], 1000));
            await Assert.That(fixture.GetEntity(path).Enqueue(message, default).Error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);
            await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(0);
        }
    }

    // It has arrived completely, so what others use is no reason to refuse it, but nothing can make room for more than the budget.
    [Test]
    [Arguments(Queue, 0, true)]
    [Arguments(Topic, 0, true)]
    [Arguments(Queue, 1, false)]
    [Arguments(Topic, 1, false)]
    public async Task A_message_that_has_arrived_is_refused_only_when_it_can_never_fit(string path, int missing, bool isAccepted)
    {
        var (_, needed) = Store(path, long.MaxValue);

        var (error, used) = Store(path, needed - missing);

        await Assert.That(error.IsSuccess).IsEqualTo(isAccepted);
        await Assert.That(used).IsEqualTo(isAccepted ? needed : 0);
        if (!isAccepted)
        {
            await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.MessageSizeExceeded);
            await Assert.That(error.Detail).Contains($"the whole memory budget of {needed - 1} bytes");
            await Assert.That(error.Detail).Contains("ROUTE127_MEMORY_BUDGET_MB");
        }
    }

    [Test]
    public async Task What_others_store_does_not_refuse_a_message_that_has_arrived()
    {
        var (_, needed) = Store(Queue, long.MaxValue);

        var (error, used) = Store(Queue, 10 * needed, others: 10 * needed - 1000);

        await Assert.That(error.IsSuccess).IsTrue();
        await Assert.That(used).IsEqualTo(11 * needed - 1000);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task A_message_that_has_arrived_in_a_transaction_is_refused_only_when_it_can_never_fit(bool isAccepted)
    {
        var message = TestMessages.CreateChunked(new byte[HeadLength], ChunkedContent.Split(new byte[BodyLength], 1000));
        var held = message.Content.ChargedBytes;
        var fixture = new TransactionFixture(memoryBudgetInBytes: isAccepted ? 2 * held : held + 1);
        fixture.CreateQueue();
        var transaction = fixture.Begin();
        var memory = fixture.Broker.Memory;
        EnqueueItem[] items = [new(message, default)];

        memory.Add(held);
        MessageChunks.BeginReceive(items, memory, held);
        var error = fixture.Broker.GetEntity(Queue).Enqueue(message, default, transaction).Error;
        MessageChunks.EndReceive(items, memory);

        await Assert.That(error.Code == BrokerErrorCode.MessageSizeExceeded).IsEqualTo(!isAccepted);
        await Assert.That(memory.UsedInBytes > held).IsEqualTo(isAccepted);
        fixture.Rollback(transaction);
        await Assert.That(memory.UsedInBytes).IsEqualTo(0);
    }

    /// <summary>Receives a message as a connection does. Returns the answer, and what the budget counts afterwards.</summary>
    private static (BrokerError Error, long Used) Store(string path, long budget, long others = 0)
    {
        var fixture = new BrokerFixture(memoryBudgetInBytes: budget);
        fixture.CreateQueue();
        fixture.CreateTopic();
        fixture.CreateSubscription();
        var message = TestMessages.CreateChunked(new byte[HeadLength], ChunkedContent.Split(new byte[BodyLength], 1000));
        var counted = message.Content.ChargedBytes;
        fixture.Memory.Add(others + counted);
        EnqueueItem[] items = [new(message, default)];

        MessageChunks.BeginReceive(items, fixture.Memory, counted);
        var error = fixture.GetEntity(path).Enqueue(message, default).Error;
        MessageChunks.EndReceive(items, fixture.Memory);

        return (error, fixture.Memory.UsedInBytes);
    }

    // The receivers let go of a copy while the topic still stores the next one, and the subscriptions do that at the same time.
    [Test]
    public async Task Chunks_are_given_back_once_when_many_threads_use_them()
    {
        const int Messages = 2000;
        var fixture = new TransactionFixture(ruleCompiler: CreateCompiler());
        fixture.Broker.CreateTopic();
        var sinks = new List<RecordingDeliverySink>();
        for (var i = 0; i < 4; i++)
        {
            fixture.Broker.CreateSubscription(name: $"sub-{i}", rule: i % 2 == 0 ? null : new RuleDescription("rule", new SqlFilter("set a")));
            sinks.Add(BrokerFixture.Receive(fixture.Broker.GetEntity(Sub($"sub-{i}")), uint.MaxValue).Sink);
        }

        var topic = fixture.Broker.GetEntity(Topic);
        await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => Task.Run(() =>
        {
            for (var i = 0; i < Messages / 4; i++)
            {
                var message = TestMessages.CreateChunked(new byte[10], ChunkedContent.Split(new byte[30], 10));
                BrokerFixture.Require(topic.Enqueue(message, default).Error);
            }
        })));

        await Assert.That(sinks.Select(sink => sink.Deliveries.Count)).IsEquivalentTo(Enumerable.Repeat(Messages, 4));
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
        await Assert.That(fixture.Entities.GetInfo(Topic).SizeInBytes).IsEqualTo(0);
    }

    // "a large message (size > 1 MB) sent to a queue is counted twice. And, a large message (size > 1 MB) sent to a topic is counted
    // X + 1 times, where X is the number of subscriptions to the topic."
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task A_large_message_counts_twice_in_a_queue_and_once_more_for_each_subscription(bool isLarge)
    {
        const long Length = HeadLength + BodyLength;
        var fixture = new TransactionFixture(ruleCompiler: CreateCompiler());
        fixture.CreateQueue();
        fixture.Broker.CreateTopic();
        var (queue, topic) = (fixture.Broker.GetEntity(Queue), fixture.Broker.GetEntity(Topic));
        var later = new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow() + Hour };

        BrokerFixture.Require(queue.Enqueue(Create(), default).Error);
        BrokerFixture.Require(topic.Enqueue(Create(), later).Error);
        await AssertSizesAsync(inQueue: isLarge ? 2 : 1, inTopic: 1);

        fixture.Subscribe("first");
        fixture.Subscribe("second");
        fixture.Advance(Hour);
        await AssertSizesAsync(inQueue: isLarge ? 2 : 1, inTopic: isLarge ? 3 : 1);

        BrokerFixture.Require(fixture.Broker.GetEntity(Sub("first")).DeleteMessages(1, DateTimeOffset.MaxValue, null).Error);
        await AssertSizesAsync(inQueue: isLarge ? 2 : 1, inTopic: isLarge ? 2 : 1);

        async Task AssertSizesAsync(int inQueue, int inTopic)
        {
            await Assert.That(fixture.Entities.GetInfo(Queue).SizeInBytes).IsEqualTo(inQueue * Length);
            await Assert.That(fixture.Entities.GetInfo(Topic).SizeInBytes).IsEqualTo(inTopic * Length);
        }

        EncodedMessage Create() => isLarge
            ? TestMessages.CreateChunked(new byte[HeadLength], ChunkedContent.Split(new byte[BodyLength], 1000))
            : TestMessages.Create(properties: new byte[HeadLength], body: new byte[BodyLength]);
    }

    /// <summary>The queue has 1 GB, so five messages of 100 MB fill it.</summary>
    [Test]
    [Arguments("alone")]
    [Arguments("batch")]
    [Arguments("transaction")]
    public async Task A_queue_is_full_when_large_messages_have_half_of_its_size(string way)
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var content = ChunkedContent.Create([], 100_000_000);
        for (var i = 0; i < 5; i++)
        {
            await Assert.That(Send()).IsEqualTo(default);
        }

        await Assert.That(Send().Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        BrokerFixture.Require(queue.DeleteMessages(1, DateTimeOffset.MaxValue, null).Error);
        await Assert.That(Send()).IsEqualTo(default);

        BrokerError Send()
        {
            var message = TestMessages.CreateChunked(new byte[HeadLength], content);
            if (way != "transaction")
            {
                return way == "alone" ? queue.Enqueue(message, default).Error : queue.EnqueueBatch([new EnqueueItem(message, default)], new long[1]);
            }

            var transaction = fixture.Begin();
            var error = queue.Enqueue(message, default, transaction).Error;
            fixture.End(transaction, commits: error.IsSuccess);

            return error;
        }
    }

    /// <summary>The test changes the limit directly.</summary>
    [Test]
    [NotInParallel]
    public async Task A_message_of_100_MB_is_forwarded_and_copied_without_an_array_for_it()
    {
        const int Length = 100_000_000;
        var fixture = new TransactionFixture(ruleCompiler: CreateCompiler());
        fixture.Subscribe("plain");
        fixture.Subscribe("changed", "set a");
        var topic = (TopicEntity)fixture.Broker.GetEntity(Topic);
        topic.Update(
            new EntitySettings((TopicDescription)topic.Description with { MaxMessageSizeInKilobytes = 100_000, MaxSizeInMegabytes = 1024 }),
            EntityTimes.GetTicks(fixture.Broker.Clock));
        var source = fixture.CreateQueue(change: queue => queue with { ForwardTo = Topic });

        // The first run creates what the entities need once.
        Run(1000);
        var allocated = Run(Length);

        await Assert.That(allocated).IsLessThan(85_000);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);

        long Run(int length)
        {
            var message = TestMessages.CreateChunked(new byte[HeadLength], ChunkedContent.Create([], length));
            var before = GC.GetAllocatedBytesForCurrentThread();
            BrokerFixture.Require(source.Enqueue(message, default).Error);
            fixture.Entities.Forward();
            var plain = BrokerFixture.Receive(fixture.Broker.GetEntity(Sub("plain")), 1);
            var changed = BrokerFixture.Receive(fixture.Broker.GetEntity(Sub("changed")), 1);
            var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            plain.Consumer.Close();
            changed.Consumer.Close();

            return ReferenceEquals(plain.Sink.Deliveries.Single().Message, message)
                && ReferenceEquals(changed.Sink.Deliveries.Single().Message.Chunks, message.Chunks)
                ? allocated
                : throw new InvalidOperationException("The copies do not share the chunks.");
        }
    }

    private static string Sub(string name) => $"{Topic}/Subscriptions/{name}";

    private static PropertyChange Set(string value) => new("x", IsSystem: false, IsRemoval: false, PropertyValue.FromString(value));

    private static FakeRuleCompiler CreateCompiler() => new(rule => new BrokerResult<IRuleEvaluator>(
        default,
        (rule.Filter as SqlFilter)?.Expression switch
        {
            "set a" => FakeRuleEvaluator.MatchAll(Set("a")),
            "set b" => FakeRuleEvaluator.MatchAll(Set("b")),
            "none" => FakeRuleEvaluator.MatchNone(),
            "fail" => FakeRuleEvaluator.Failing("error"),
            _ => FakeRuleEvaluator.MatchAll(),
        }));

    /// <param name="scenario">What to run.</param>
    /// <param name="comparesReceived">False when others fill the budget, because a message that has arrived is then still stored.</param>
    private static async Task CompareAsync(Action<Scenario> scenario, bool comparesReceived = true)
    {
        var chunks = Run(Shape.Chunks);
        var received = comparesReceived ? Run(Shape.Received) : chunks;
        var oneBlock = Run(Shape.OneBlock);
        var head = Run(Shape.Head);

        await Assert.That(chunks.Steps.Count).IsGreaterThan(0);
        foreach (var run in (Scenario[])[chunks, received])
        {
            await Assert.That(run.Steps.Select(step => step.Seen))
                .IsEquivalentTo(oneBlock.Steps.Select(step => step.Seen), CollectionOrdering.Matching);
            await Assert.That(run.Steps.Select(step => (double)(step.Used - step.Expected * run.ChargedBytes)))
                .IsEquivalentTo(head.Steps.Select(step => (double)step.Used), CollectionOrdering.Matching);
        }

        foreach (var run in (Scenario[])[chunks, received, oneBlock, head])
        {
            await Assert.That(run.Mismatch).IsFalse();
            await Assert.That(run.DeleteEntities()).IsEqualTo(0);
        }

        Scenario Run(Shape shape)
        {
            var run = new Scenario(shape);
            scenario(run);

            return run;
        }
    }

    private enum Shape
    {
        Chunks,
        Received,
        OneBlock,
        Head,
    }

    /// <param name="Expected">How many messages are still somewhere.</param>
    /// <param name="Used">What the memory budget counts.</param>
    /// <param name="Seen">What a client can see: the size of every entity, and their messages.</param>
    private sealed record Step(int Expected, long Used, string Seen);

    private sealed class Scenario(Shape shape)
    {
        public const long MemoryLimit = 1L << 40;

        private readonly List<IBrokerTransaction> _transactions = [];
        private readonly byte[] _body = ChunkedContent.CreateBytes(BodyLength);

        // The messages whose send is not known to have ended.
        private readonly List<EnqueueItem> _received = [];

        public TransactionFixture Fixture { get; } = new(ruleCompiler: CreateCompiler(), memoryBudgetInBytes: MemoryLimit);

        public List<Step> Steps { get; } = [];

        public long ChargedBytes { get; private set; }

        /// <summary>Whether a queue ever counted another size for its limit than for clients.</summary>
        public bool Mismatch { get; private set; }

        public DateTimeOffset Now => Fixture.Broker.Clock.GetUtcNow();

        /// <summary>
        /// Creates a message to send. Get the entity first, because <see cref="Get"/> ends the hold of a message that has arrived.
        /// </summary>
        public EncodedMessage Create()
        {
            var head = new byte[HeadLength];
            if (shape is Shape.OneBlock or Shape.Head)
            {
                return TestMessages.Create(properties: head, body: shape == Shape.Head ? default : _body.AsSpan());
            }

            var message = TestMessages.CreateChunked(head, ChunkedContent.Split(_body, 1000));
            ChargedBytes = message.Content.ChargedBytes;
            if (shape == Shape.Received)
            {
                // The connection does not count exactly what the broker does.
                const int Counted = 5000;
                var memory = Fixture.Broker.Memory;
                memory.Add(Counted);
                _received.Add(new EnqueueItem(message, default));
                MessageChunks.BeginReceive([_received[^1]], memory, Counted);
            }

            return message;
        }

        /// <summary>Returns an entity. Any send before this has ended.</summary>
        public IMessageEntity Get(string path)
        {
            EndReceive();

            return Fixture.Broker.GetEntity(path);
        }

        public void Subscribe(string name, params string[] rules) => Fixture.Subscribe(name, rules);

        public void Send(string path, SendOptions options = default, IBrokerTransaction? transaction = null)
        {
            var entity = Get(path);
            var message = Create();
            if (options.MessageId is { } id)
            {
                // Forwarding reads it there.
                Fixture.Broker.Properties.SetProperties(message, new FakeMessagePropertyReader(
                    system: new Dictionary<string, PropertyValue> { ["MessageId"] = PropertyValue.FromString(id) }));
            }

            BrokerFixture.Require(entity.Enqueue(message, options, transaction).Error);
        }

        /// <summary>Starts a transaction. Each can have only one queue or topic.</summary>
        public IBrokerTransaction Begin()
        {
            _transactions.Add(Fixture.Begin());

            return _transactions[^1];
        }

        /// <summary>Ends all transactions.</summary>
        public void End(bool commits)
        {
            EndReceive();
            foreach (var transaction in _transactions)
            {
                Fixture.End(transaction, commits);
            }
        }

        public void Refuse(BrokerError error)
        {
            if (error.Code != BrokerErrorCode.ServerBusy)
            {
                throw new InvalidOperationException($"The send was not refused, but gave {error}.");
            }
        }

        public void Receive(string path)
        {
            var (sink, consumer) = BrokerFixture.Receive(Get(path), credit: 1);
            consumer.Close();
            _ = sink.Deliveries.Single();
        }

        public void Settle(string path, SettlementKind kind, string? value = null)
        {
            var entity = (MessageEntity)Get(path);
            BrokerFixture.Require(entity.Settle(
                TransactionFixture.Lock(entity).Single().LockToken,
                new Settlement(kind) { PropertiesToModify = value is null ? null : [Set(value)] }));
        }

        public void ReceiveDeferred(string path, long number) => BrokerFixture.Require(
            Get(path).ReceiveBySequenceNumber([number], ReceiveMode.ReceiveAndDelete, null, new OutgoingDelivery[1]).Error);

        public void Forward()
        {
            EndReceive();
            Fixture.Entities.Forward();
        }

        public void DeleteAll(params string[] paths)
        {
            foreach (var path in paths)
            {
                BrokerFixture.Require(Get(path).DeleteMessages(100, DateTimeOffset.MaxValue, null).Error);
            }
        }

        /// <summary>Notes the state, to compare it with that of the other runs.</summary>
        public void Check(int messages)
        {
            EndReceive();
            var seen = new List<string>();
            foreach (var path in (string[])
                     [Queue, DeadLetters, "queue/$Transfer/$DeadLetterQueue", Target, Topic, .. Subscriptions(), .. Subscriptions().Select(path => path + "/$DeadLetterQueue")])
            {
                if (!Fixture.Broker.Broker.TryGetEntity(path, out var entity))
                {
                    continue;
                }

                // A session needs its name for a peek, and the topic keeps nothing that can be seen.
                var deliveries = entity is MessageEntity { Sessions: null } store ? TopicFixture.Peek(store) : [];
                seen.Add($"{path}: {GetSizeOfMessages(path, entity)} {string.Join(' ', deliveries.Select(Describe))}");
            }

            foreach (var path in (string[])[Queue, Target])
            {
                // What the limit of a queue counts is what clients see.
                if (Fixture.Broker.Broker.TryGetEntity(path, out var entity))
                {
                    var size = ((ITransactionTarget)entity).Size;
                    Mismatch |= size.Bytes - size.PendingBytes != Fixture.Namespace.GetRuntimeInfo(path)!.Value.SizeInBytes;
                }
            }

            Steps.Add(new Step(messages, Fixture.Broker.Memory.UsedInBytes, string.Join(Environment.NewLine, seen)));

            string Describe(OutgoingDelivery delivery) =>
                $"{delivery.SequenceNumber} {delivery.State} {delivery.Message.Length} {delivery.Message.Sections} "
                + Convert.ToHexString(SHA256.HashData(TestMessages.GetBytes(delivery.Message)));
        }

        /// <summary>
        /// Returns the size of an entity without what its records add for large messages. That is half of what each store counts, because
        /// a store counts such a message twice.
        /// </summary>
        private long? GetSizeOfMessages(string path, IMessageEntity entity)
        {
            var isLarge = shape is Shape.Chunks or Shape.Received;
            if (Fixture.Namespace.GetRuntimeInfo(path)?.SizeInBytes is not { } size)
            {
                return (entity as MessageEntity)?.GetContent().SizeInBytes / (isLarge ? 2 : 1);
            }

            string[] stores = path == Topic
                ? [.. Subscriptions(), .. Subscriptions().Select(name => name + "/$DeadLetterQueue"), $"{Topic}/$Transfer/$DeadLetterQueue"]
                : [path, $"{path}/$DeadLetterQueue", $"{path}/$Transfer/$DeadLetterQueue"];
            var stored = stores.Sum(name =>
                Fixture.Broker.Broker.TryGetEntity(name, out var store) && store is MessageEntity messages ? messages.GetContent().SizeInBytes : 0);

            return isLarge ? size - stored / 2 : size;
        }

        /// <summary>Deletes everything, and returns what is still counted.</summary>
        public long DeleteEntities()
        {
            Fixture.Namespace.DeleteQueue(Queue);
            Fixture.Namespace.DeleteTopic(Topic);
            Fixture.Namespace.DeleteQueue(Target);

            return Fixture.Broker.Memory.UsedInBytes;
        }

        private void EndReceive()
        {
            MessageChunks.EndReceive([.. _received], Fixture.Broker.Memory);
            _received.Clear();
        }

        private static string[] Subscriptions() =>
            [.. ((string[])["plain", "changed", "both", "first", "second", "failing", "none", "shared", "other", "forwarding"]).Select(Sub)];
    }
}

internal static class LargeMessageExtensions
{
    /// <summary>Creates a subscription whose rules have these expressions, and the topic if there is none.</summary>
    public static void Subscribe(this TransactionFixture fixture, string name, params string[] rules)
    {
        if (fixture.Namespace.GetTopic("topic") is null)
        {
            fixture.Broker.CreateTopic();
        }

        fixture.Broker.CreateSubscription(name: name, rule: rules.Length == 0 ? null : new RuleDescription("rule 0", new SqlFilter(rules[0])));
        for (var i = 1; i < rules.Length; i++)
        {
            BrokerFixture.Require(fixture.Namespace.CreateRule("topic", name, new RuleDescription($"rule {i}", new SqlFilter(rules[i]))));
        }
    }
}
