using Microsoft.Extensions.Time.Testing;
using Route127.Amqp.Server.Tests;
using Route127.Testing;
using Route127.Tests.Shared;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <summary>
/// What an entity leaves behind when an allocation fails in the middle of a change. Each test repeats its steps and lets the first
/// marked allocation fail, then the second and so on, until there is none left to fail. A change of the order is therefore noticed.
/// Afterwards, every message can be received, or has a lock that ends.
/// </summary>
public partial class AllocationFaultTests
{
    private const string Session = "session";
    private static readonly TimeSpan Retry = LockTimer.RetryDelay;

    [Test]
    public async Task Message_that_cannot_be_locked_is_delivered_later()
    {
        await RepeatAsync(async number =>
        {
            var fixture = new EntityFixture();
            fixture.Send();
            var sink = new RecordingDeliverySink();
            var consumer = fixture.AddConsumer(sink, mode: ReceiveMode.PeekLock);

            var hasFailed = AllocationFault.Run(number, () => consumer.UpdateCredit(10, drain: false));
            await Assert.That(sink.Deliveries.Count).IsEqualTo(hasFailed ? 0 : 1);

            // Without another call.
            fixture.Clock.Advance(Retry);
            await Assert.That(sink.Deliveries.Count).IsEqualTo(1);
            fixture.Clock.Advance(EntityFixture.LockDuration);
            await Assert.That(sink.Deliveries.Count).IsEqualTo(2);
            await Assert.That(fixture.Settle(sink.Deliveries[1], SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.None);
            await Assert.That(fixture.Peek()).IsEmpty();

            return hasFailed;
        });
    }

    // The sender must not get an error for a message that is stored, because it would send it again.
    [Test]
    public async Task Send_succeeds_when_the_message_cannot_be_locked()
    {
        await RepeatAsync(async number =>
        {
            var fixture = new EntityFixture();
            var sink = new RecordingDeliverySink();
            fixture.AddConsumer(sink, credit: 1, ReceiveMode.PeekLock);
            var isSent = false;

            var hasFailed = AllocationFault.Run(number, () =>
            {
                fixture.Send();
                isSent = true;
            });
            await Assert.That(sink.Deliveries.Count).IsEqualTo(hasFailed ? 0 : 1);
            await Assert.That(fixture.Entity.GetStoredCount()).IsEqualTo(isSent ? 1 : 0);

            fixture.Clock.Advance(Retry);
            await Assert.That(sink.Deliveries.Count).IsEqualTo(isSent ? 1 : 0);

            return hasFailed;
        });
    }

    [Test]
    public async Task Message_of_a_session_that_cannot_be_locked_is_delivered_later()
    {
        await RepeatAsync(async number =>
        {
            var fixture = new SessionFixture();
            fixture.Send();
            var (sink, consumer) = fixture.Receive(fixture.Accept(), credit: 0);

            var hasFailed = AllocationFault.Run(number, () => consumer.UpdateCredit(10, drain: false));
            await Assert.That(sink.Deliveries.Count).IsEqualTo(hasFailed ? 0 : 1);

            fixture.Clock.Advance(Retry);
            await Assert.That(sink.Deliveries.Count).IsEqualTo(1);
            await Assert.That(fixture.Settle(sink.Deliveries[0])).IsEqualTo(BrokerErrorCode.None);
            await Assert.That(fixture.Peek()).IsEmpty();

            return hasFailed;
        });
    }

    [Test]
    [Arguments(1)]
    [Arguments(10)]
    public async Task Locks_whose_end_fails_end_later(int maxDeliveryCount)
    {
        await RepeatAsync(async number =>
        {
            var fixture = new EntityFixture(maxDeliveryCount);
            fixture.SendMany(3);
            fixture.Lock(3);

            var hasFailed = AllocationFault.Run(number, () => fixture.Clock.Advance(EntityFixture.LockDuration));
            await HealAsync(() => fixture.Clock.Advance(Retry), () => fixture.Lock(3), () => fixture.Clock.Advance(EntityFixture.LockDuration));

            // Also the one that had to be delivered once more is dead-lettered in the end.
            await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(0);
            await Assert.That(TopicFixture.Peek(fixture.DeadLetterQueue).Length).IsEqualTo(maxDeliveryCount == 1 ? 3 : 0);
            await Assert.That(fixture.Lock(3).Length).IsEqualTo(maxDeliveryCount == 1 ? 0 : 3);

            return hasFailed;
        }, canHaveNone: maxDeliveryCount > 1);
    }

    [Test]
    [Arguments(1)]
    [Arguments(10)]
    public async Task Session_lock_whose_end_fails_ends_later(int maxDeliveryCount)
    {
        await RepeatAsync(async number =>
        {
            var fixture = new SessionFixture(maxDeliveryCount);
            fixture.SendMany(3);
            var (sink, _) = fixture.Receive(fixture.Accept(), credit: 3);
            await Assert.That(sink.Deliveries.Count).IsEqualTo(3);

            var hasFailed = AllocationFault.Run(number, () => fixture.Clock.Advance(SessionFixture.LockDuration));
            fixture.Clock.Advance(Retry);
            await Assert.That(sink.ClosedReasons.Count).IsEqualTo(1);

            // Nobody holds the session, and its messages are in order.
            var (next, _) = fixture.Receive(fixture.Accept(), credit: 3);
            var moved = TopicFixture.Peek(fixture.DeadLetterQueue).Length;
            await Assert.That(next.Deliveries.Count + moved).IsEqualTo(3);
            await Assert.That(next.Numbers()).IsEquivalentTo(next.Numbers().Order(), CollectionOrdering.Matching);
            await Assert.That(moved).IsGreaterThanOrEqualTo(maxDeliveryCount == 1 ? 2 : 0);

            return hasFailed;
        });
    }

    [Test]
    public async Task Waiting_caller_does_not_stop_the_end_of_a_session_lock()
    {
        await RepeatAsync(async number =>
        {
            var fixture = new SessionFixture();
            fixture.Send();
            fixture.Accept();
            var wait = fixture.StartAccept();

            var hasFailed = AllocationFault.Run(number, () => fixture.Clock.Advance(SessionFixture.LockDuration));
            fixture.Clock.Advance(Retry);

            // Either the caller has it, or it is free. The result of the caller can arrive later, on another thread.
            var free = fixture.TryAccept();
            var held = free.IsSuccess ? free.Value : BrokerFixture.Require(await wait);
            await Assert.That(fixture.Receive(held, credit: 1).Sink.Deliveries.Count).IsEqualTo(1);

            return hasFailed;
        });
    }

    [Test]
    public async Task Session_that_cannot_be_locked_leaves_nothing_behind()
    {
        await RepeatAsync(async number =>
        {
            var fixture = new SessionFixture();

            var hasFailed = AllocationFault.Run(number, () => fixture.Accept());
            await Assert.That(fixture.Sessions.Count).IsEqualTo(hasFailed ? 0 : 1);
            await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(hasFailed ? 0 : 1);

            return hasFailed;
        });
    }

    [Test]
    [Arguments(SettlementKind.Abandon, 1)]
    [Arguments(SettlementKind.Abandon, 10)]
    [Arguments(SettlementKind.DeadLetter, 10)]
    public async Task Message_that_cannot_be_settled_keeps_its_lock(SettlementKind kind, int maxDeliveryCount)
    {
        await RepeatAsync(async number =>
        {
            var fixture = new EntityFixture(maxDeliveryCount);
            fixture.Send();
            var delivery = fixture.Lock().Single();
            var isSettled = false;

            var hasFailed = AllocationFault.Run(number, () => isSettled = fixture.Settle(delivery, kind) == BrokerErrorCode.None);
            if (!isSettled)
            {
                await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(1);
                await Assert.That(fixture.Settle(delivery, kind)).IsEqualTo(BrokerErrorCode.None);
            }

            await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(0);
            await Assert.That(fixture.Peek().Length + TopicFixture.Peek(fixture.DeadLetterQueue).Length).IsEqualTo(1);
            var isMoved = TopicFixture.Peek(fixture.DeadLetterQueue).Length == 1;
            await Assert.That(isMoved || fixture.Lock().Length == 1).IsTrue();

            return hasFailed;
        }, canHaveNone: kind == SettlementKind.Abandon && maxDeliveryCount > 1);
    }

    [Test]
    public async Task Renewed_lock_ends_when_its_new_end_cannot_be_stored()
    {
        await RepeatAsync(async number =>
        {
            var fixture = new EntityFixture();

            // The heap is full, so the next entry needs memory.
            fixture.SendMany(4);
            var delivery = fixture.Lock(4)[0];
            fixture.Clock.Advance(EntityFixture.LockDuration / 2);

            var hasFailed = AllocationFault.Run(number, () => fixture.Entity.RenewLock(delivery.LockToken));
            fixture.Clock.Advance(EntityFixture.LockDuration / 2);
            await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(hasFailed ? 0 : 1);
            fixture.Clock.Advance(EntityFixture.LockDuration / 2);
            await Assert.That(fixture.Lock(4).Length).IsEqualTo(4);

            return hasFailed;
        });
    }

    [Test]
    public async Task Renewed_session_lock_ends_when_its_new_end_cannot_be_stored()
    {
        await RepeatAsync(async number =>
        {
            var fixture = new SessionFixture();
            ISessionLock[] held = [.. Enumerable.Range(0, 4).Select(i => fixture.Accept($"{i}"))];
            var end = held[0].LockedUntil;
            fixture.Clock.Advance(SessionFixture.LockDuration / 2);

            var hasFailed = AllocationFault.Run(number, () => fixture.Sessions.RenewLock("0"));
            await Assert.That(held[0].LockedUntil).IsEqualTo(hasFailed ? end : end + (SessionFixture.LockDuration / 2));
            fixture.Clock.Advance(SessionFixture.LockDuration);
            await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(0);

            return hasFailed;
        });
    }

    [Test]
    [Arguments(10)]
    [Arguments(5_000)]
    public async Task Deferred_messages_stay_deferred_when_they_cannot_be_locked(int count)
    {
        await RepeatAsync(async number =>
        {
            var fixture = new EntityFixture();
            var numbers = Defer(count, fixture);
            var destination = new OutgoingDelivery[count];

            var hasFailed = AllocationFault.Run(
                number, () => fixture.Entity.ReceiveBySequenceNumber(numbers, ReceiveMode.PeekLock, sessionId: null, destination));
            await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(hasFailed ? 0 : count);
            if (hasFailed)
            {
                await Assert.That(fixture.Entity.ReceiveBySequenceNumber(numbers, ReceiveMode.PeekLock, null, destination).Value).IsEqualTo(count);
            }

            await Assert.That(fixture.Settle(destination[^1], SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.None);

            return hasFailed;
        });

        static long[] Defer(int count, EntityFixture fixture)
        {
            // One at a time, so that the table stays small.
            fixture.SendMany(count);
            var numbers = new long[count];
            for (var i = 0; i < count; i++)
            {
                var delivery = fixture.Lock().Single();
                fixture.Settle(delivery, SettlementKind.Defer);
                numbers[i] = delivery.SequenceNumber;
            }

            return numbers;
        }
    }

    [Test]
    public async Task Deferred_messages_of_a_session_stay_deferred_when_they_cannot_be_locked()
    {
        const int Count = 10;
        await RepeatAsync(async number =>
        {
            var fixture = new SessionFixture();
            fixture.SendMany(Count);
            var (sink, consumer) = fixture.Receive(fixture.Accept(), credit: 0);

            // One at a time, so that the table stays small.
            for (var i = 0; i < Count; i++)
            {
                consumer.UpdateCredit(1, drain: false);
                fixture.Settle(sink.Deliveries[i], SettlementKind.Defer);
            }

            var numbers = sink.Numbers();
            var destination = new OutgoingDelivery[Count];
            var hasFailed = AllocationFault.Run(
                number, () => fixture.Entity.ReceiveBySequenceNumber(numbers, ReceiveMode.PeekLock, Session, destination));
            if (hasFailed)
            {
                await Assert.That(fixture.Entity.ReceiveBySequenceNumber(numbers, ReceiveMode.PeekLock, Session, destination).Value)
                    .IsEqualTo(Count);
            }

            foreach (var delivery in destination)
            {
                await Assert.That(fixture.Settle(delivery)).IsEqualTo(BrokerErrorCode.None);
            }

            return hasFailed;
        });
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Settlement_that_cannot_join_a_transaction_leaves_the_lock(bool isChanged)
    {
        await RepeatAsync(async number =>
        {
            var fixture = new TransactionFixture();
            var queue = fixture.CreateQueue();
            var delivery = fixture.SendAndLock(queue);
            var transaction = fixture.Begin();
            var used = fixture.Broker.Memory.UsedInBytes;
            var settlement = isChanged
                ? new Settlement(SettlementKind.DeadLetter) { DeadLetterReason = "reason" }
                : new Settlement(SettlementKind.Complete);

            var hasFailed = AllocationFault.Run(number, () => queue.Settle(delivery.LockToken, settlement, transaction));
            if (hasFailed)
            {
                await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);

                // The transaction does not have it, so its end changes nothing.
                fixture.End(transaction, commits: true);
                fixture.Advance(TimeSpan.FromMinutes(1));
                await Assert.That(TransactionFixture.Lock(queue).Single().DeliveryCount).IsEqualTo(1);
            }

            return hasFailed;
        });
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Operation_of_a_session_that_cannot_join_a_transaction_leaves_the_lock(bool isState)
    {
        await RepeatAsync(async number =>
        {
            var fixture = new TransactionFixture();
            var queue = fixture.CreateQueue(change: description => description with { RequiresSession = true });
            fixture.Send("queue", null, options: new SendOptions { SessionId = Session });
            var held = await AcceptAsync(queue);
            var sink = new RecordingDeliverySink();
            BrokerFixture.Require(queue.AddConsumer(sink, new ConsumerOptions(ReceiveMode.PeekLock, held))).UpdateCredit(1, drain: false);
            var transaction = fixture.Begin();
            var used = fixture.Broker.Memory.UsedInBytes;

            var hasFailed = AllocationFault.Run(number, () =>
            {
                if (isState)
                {
                    queue.Sessions!.SetState(Session, new byte[] { 1, 2 }, held, transaction);
                }
                else
                {
                    queue.Settle(sink.Deliveries[0].LockToken, new Settlement(SettlementKind.Complete), transaction);
                }
            });
            if (hasFailed)
            {
                await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
                fixture.End(transaction, commits: true);
                await Assert.That(queue.Sessions!.GetState(Session, held).State).IsNull();

                // Nothing pins the lock, so it ends at its time.
                fixture.Advance(TimeSpan.FromMinutes(1));
                await Assert.That(sink.ClosedReasons.Count).IsEqualTo(1);
                await Assert.That((await AcceptAsync(queue)).SessionId).IsEqualTo(Session);
            }

            return hasFailed;
        });

        static async Task<ISessionLock> AcceptAsync(MessageEntity queue) =>
            BrokerFixture.Require(await queue.Sessions!.AcceptAsync(Session, TimeSpan.Zero, CancellationToken.None));
    }

    // The time of the locks is over, so the rollback ends them.
    [Test]
    public async Task Rollback_returns_every_message_when_there_is_no_memory()
    {
        await RepeatAsync(async number =>
        {
            var fixture = new TransactionFixture();
            var queue = fixture.CreateQueue(change: description => description with { MaxDeliveryCount = 1 });
            fixture.Send("queue", null);
            fixture.Send("queue", null);
            var deliveries = TransactionFixture.Lock(queue, 2);
            var transaction = fixture.Begin();
            foreach (var delivery in deliveries)
            {
                TransactionFixture.Settle(queue, delivery, transaction);
            }

            fixture.Advance(TimeSpan.FromSeconds(61));
            var hasFailed = AllocationFault.Run(number, () => fixture.Rollback(transaction));
            for (var i = 0; i < 3; i++)
            {
                fixture.Advance(Retry);
                TransactionFixture.Lock(queue, 2);
                fixture.Advance(TimeSpan.FromMinutes(1));
            }

            await Assert.That(TopicFixture.Peek(queue.DeadLetterQueue!).Length).IsEqualTo(2);

            return hasFailed;
        });
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Forwarded_message_that_expires_does_not_get_lost(bool stopsForwarding)
    {
        await RepeatAsync(async number =>
        {
            var fixture = new ForwardingFixture();
            fixture.CreateQueue("target");
            var description = new QueueDescription("source") { ForwardTo = "target", DeadLetteringOnMessageExpiration = true };
            var source = fixture.CreateQueue(description);
            fixture.Send("source", timeToLive: TimeSpan.FromMinutes(1));

            // It expires while the forwarder has it, and the forwarder has to return it.
            fixture.Broker.Properties.Creating = () =>
            {
                fixture.Broker.Properties.Creating = null;
                fixture.Broker.Clock.Advance(TimeSpan.FromMinutes(2));
                throw new OutOfMemoryException();
            };
            var hasFailed = AllocationFault.Run(number, () => fixture.Forward());
            if (stopsForwarding)
            {
                fixture.Update("source", _ => description with { ForwardTo = "" });
            }

            await HealAsync(
                () => fixture.Broker.ConnectionClock.Advance(Retry), () => fixture.Forward(),
                () => fixture.Broker.Clock.Advance(Retry));
            if (stopsForwarding)
            {
                // Only a listener or a forwarder lets messages expire.
                BrokerFixture.Receive(source, credit: 1).Consumer.Close();
            }

            await Assert.That(ForwardingFixture.Peek(source.DeadLetterQueue!).Length).IsEqualTo(1);
            await Assert.That(fixture.GetInfo("source").TransferMessageCount).IsEqualTo(0);

            return hasFailed;
        });
    }

    [Test]
    public async Task Refused_message_is_dead_lettered_once_when_the_move_fails()
    {
        await RepeatAsync(async number =>
        {
            var fixture = new ForwardingFixture();
            fixture.CreateQueue("target");
            var source = fixture.CreateQueue("source", "target");
            BrokerFixture.Require(fixture.Namespace.DeleteQueue("target"));
            fixture.Send("source", "1");
            fixture.Send("source", "2");

            var hasFailed = AllocationFault.Run(number, () => fixture.Forward());
            fixture.Broker.ConnectionClock.Advance(Retry);
            fixture.Forward();

            await Assert.That(ForwardingFixture.PeekBodies(fixture.GetFailed("source"))).IsEquivalentTo(["1", "2"], CollectionOrdering.Matching);
            await Assert.That(source.GetStoredCount()).IsEqualTo(0);

            return hasFailed;
        });
    }

    // Some subscriptions can have their copy, so nobody may send it again.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Partly_sent_message_is_not_sent_again_when_it_cannot_be_dead_lettered(bool isTransfer)
    {
        var evaluations = 0;
        var fixture = new TransactionFixture(ruleCompiler: FakeRuleCompiler.Returning(new FakeRuleEvaluator(_ =>
            ++evaluations == 1 ? throw new OutOfMemoryException() : new RuleEvaluation(RuleOutcome.Match, null, null))));
        var subscription = fixture.Entities.Subscribe("topic", "sub");
        BrokerFixture.Require(fixture.Namespace.CreateRule("topic", "sub", new RuleDescription("failing", new SqlFilter("fake"))));
        fixture.Entities.CreateQueue("source", isTransfer ? null : "topic");
        if (isTransfer)
        {
            var transaction = fixture.Begin();
            fixture.SendVia("source", "topic", transaction);
            fixture.End(transaction, commits: true);
        }
        else
        {
            fixture.Entities.Send("source");
        }

        AllocationFault.RunWithoutMemory(() => fixture.Entities.Forward());
        await Assert.That(evaluations).IsEqualTo(1);
        await Assert.That(fixture.Entities.GetInfo("source").TransferMessageCount).IsEqualTo(1);

        fixture.Broker.ConnectionClock.Advance(Retry);
        fixture.Entities.Forward();

        await Assert.That(evaluations).IsEqualTo(1);
        await Assert.That(ForwardingFixture.Peek(subscription)).IsEmpty();
        await Assert.That(ForwardingFixture.PeekBodies(fixture.Entities.GetFailed("source"))).IsEquivalentTo(["body"]);
        await Assert.That(fixture.Entities.GetInfo("source").TransferMessageCount).IsEqualTo(0);
    }

    [Test]
    public async Task Suspended_locks_resume_without_memory()
    {
        const int Suspended = 100;
        var clock = new FakeTimeProvider();
        var locks = new LockTracker(clock, () => { });
        var end = clock.GetUtcNow().UtcTicks + TimeSpan.TicksPerMinute;
        var tokens = Enumerable.Range(0, Suspended).Select(_ => Guid.NewGuid()).ToArray();
        for (var i = 0; i < Suspended; i++)
        {
            locks.Add(tokens[i], new MessageLock(i, end));
            locks.Suspend(tokens[i]);

            // The old entry does not count any more.
            locks.Renew(tokens[i], end + i + 1);
        }

        // Others take every free place, and their end drops the stale entries and makes the tables smaller.
        for (var count = 1; count <= 5_000; count *= 7)
        {
            var others = Enumerable.Range(0, count).Select(_ => Guid.NewGuid()).ToArray();
            foreach (var token in others)
            {
                locks.Add(token, new MessageLock(1_000, end));
            }

            foreach (var token in others)
            {
                locks.Remove(token);
            }
        }

        var capacity = locks.Capacity;
        var before = GC.GetAllocatedBytesForCurrentThread();
        foreach (var token in tokens)
        {
            locks.Resume(token);
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0);
        await Assert.That(locks.Capacity).IsEqualTo(capacity);
        await Assert.That(TakeAll(locks, long.MaxValue - 1)).IsEqualTo(Suspended);
    }

    [Test]
    public async Task Locks_stay_consistent_whichever_allocation_fails()
    {
        // Enough to make the tables grow, drop stale entries and shrink again.
        const int Locks = 3_000;
        await RepeatAsync(async number =>
        {
            var clock = new FakeTimeProvider();
            var locks = new LockTracker(clock, () => { });
            var end = clock.GetUtcNow().UtcTicks + TimeSpan.TicksPerMinute;
            var held = new HashSet<Guid>();
            var suspended = new HashSet<Guid>();
            var hasFailed = AllocationFault.Run(number, () =>
            {
                for (var i = 0; i < Locks; i++)
                {
                    var token = Guid.NewGuid();
                    locks.Add(token, new MessageLock(i, end + i));
                    held.Add(token);
                    if (i % 3 == 0)
                    {
                        locks.Renew(token, end + (2 * i) + 1);
                    }
                    else if (i % 50 == 1)
                    {
                        locks.Suspend(token);
                        suspended.Add(token);
                    }
                }

                foreach (var token in held.Except(suspended).Skip(10).ToArray())
                {
                    locks.Remove(token);
                    held.Remove(token);
                }
            });

            await Assert.That(locks.Count).IsEqualTo(held.Count);
            foreach (var token in suspended)
            {
                locks.Resume(token);
            }

            await Assert.That(TakeAll(locks, long.MaxValue - 1)).IsEqualTo(held.Count);

            return hasFailed;
        });
    }

    private static int TakeAll(LockTracker locks, long now)
    {
        var count = 0;
        while (locks.TryGetEnded(now, out var token, out _))
        {
            locks.Remove(token);
            count++;
        }

        return count;
    }

    /// <summary>Does the steps that come by themselves in time, often enough for each of them to follow each other one.</summary>
    private static Task HealAsync(params Action[] steps)
    {
        for (var i = 0; i < 3; i++)
        {
            foreach (var step in steps)
            {
                step();
            }
        }

        return Task.CompletedTask;
    }

    /// <summary>Calls a test with 1, 2 and so on until it returns that no allocation has failed.</summary>
    private static async Task RepeatAsync(Func<int, Task<bool>> test, bool canHaveNone = false)
    {
        var number = 1;
        while (await test(number))
        {
            number++;
        }

        // Otherwise the test proves nothing.
        await Assert.That(number > 1 || canHaveNone).IsTrue();
    }
}
