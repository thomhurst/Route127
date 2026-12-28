using Route127.Amqp.Server.Tests;
using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <content>Operations that join a transaction, and its commit.</content>
public partial class AllocationFaultTests
{
    private static readonly SettlementKind[] Settled =
        [SettlementKind.Complete, SettlementKind.Abandon, SettlementKind.Release, SettlementKind.Defer, SettlementKind.DeadLetter];

    [Test]
    [MatrixDataSource]
    public async Task Commit_does_everything_or_nothing(TransactionTarget target, [Matrix(1, 10)] int maxDeliveryCount)
    {
        var expected = 0L;
        await RepeatAsync(async number =>
        {
            var client = await TransactionClient.CreateAsync(target, maxDeliveryCount);
            var fixture = client.Fixture;
            var before = client.Describe();
            var transaction = client.Start();
            var isCommitted = false;

            var hasFailed = AllocationFault.Run(number, () => isCommitted = fixture.Commit(transaction) == BrokerErrorCode.None);
            if (!isCommitted)
            {
                // Also the locks are there, because the same settlements succeed again.
                await Assert.That(client.Describe()).IsEqualTo(before);
                fixture.End(client.Start(), commits: true);
            }

            await HealAsync(() => fixture.Advance(Retry));
            await client.AssertCommittedAsync(maxDeliveryCount);
            if (maxDeliveryCount > 1)
            {
                expected = await AssertSameAsync(expected, fixture);
            }

            return hasFailed;
        });
    }

    [Test]
    [MatrixDataSource]
    public async Task Operation_that_cannot_join_a_transaction_changes_nothing(TransactionTarget target)
    {
        await RepeatAsync(async number =>
        {
            var client = await TransactionClient.CreateAsync(target, maxDeliveryCount: 10);
            var fixture = client.Fixture;
            var before = client.Describe();
            var transaction = fixture.Begin();

            // Each operation is complete or not there, so the rollback returns everything.
            var hasFailed = AllocationFault.Run(number, () => client.Send(transaction));
            fixture.End(transaction, commits: false);

            await Assert.That(client.Describe()).IsEqualTo(before);

            // Nothing stands in the way of the next transaction.
            fixture.End(client.Start(), commits: true);
            await HealAsync(() => fixture.Advance(Retry));
            await client.AssertCommittedAsync(maxDeliveryCount: 10);

            return hasFailed;
        });
    }

    [Test]
    public async Task Send_that_cannot_join_a_transaction_is_not_part_of_the_commit()
    {
        await RepeatAsync(async number =>
        {
            var fixture = new TransactionFixture();
            var queue = CreateQueue(fixture, requiresSession: false);
            var transaction = fixture.Begin();
            fixture.Send("queue", transaction, "0", new SendOptions { MessageId = "first" });
            var items = CreateBatch(fixture, isScheduled: false, hasTimeToLive: false);
            var isSent = false;

            var hasFailed = AllocationFault.Run(number, () =>
            {
                BrokerFixture.Require(queue.EnqueueBatch(items, new long[items.Length], transaction));
                isSent = true;
            });
            fixture.End(transaction, commits: true);

            await Assert.That(queue.GetStoredCount() + queue.DeadLetterQueue!.GetStoredCount()).IsEqualTo(isSent ? items.Length + 1 : 1);

            return hasFailed;
        });
    }

    /// <summary>What a transaction uses. It can only have one top-level entity.</summary>
    public enum TransactionTarget
    {
        Queue,
        SessionQueue,
        Topic,
    }

    /// <summary>A client that does everything that one transaction can do to an entity with messages.</summary>
    private sealed class TransactionClient
    {
        private readonly string _path;

        // The queue, or the first subscription of the topic. The client has locked its first messages.
        private readonly MessageEntity _receiver;
        private readonly MessageEntity[] _others = [];
        private readonly long[] _scheduled;
        private OutgoingDelivery[] _locked = [];
        private ISessionLock? _held;

        private TransactionClient(TransactionTarget target, int maxDeliveryCount)
        {
            _path = target == TransactionTarget.Topic ? "topic" : "queue";
            Fixture.CreateQueue("target");
            if (target == TransactionTarget.Topic)
            {
                var subscriptions = Subscribe(Fixture, requiresSession: false, maxDeliveryCount);
                _receiver = subscriptions[0];
                _others = subscriptions[1..];
            }
            else
            {
                _receiver = Fixture.CreateQueue(change: description => description with
                {
                    MaxDeliveryCount = maxDeliveryCount,
                    RequiresDuplicateDetection = true,
                    RequiresSession = target == TransactionTarget.SessionQueue,
                });
            }

            foreach (var kind in Settled)
            {
                BrokerFixture.Require(
                    Fixture.Broker.GetEntity(_path).Enqueue(CreateChunked($"{kind}"), new SendOptions { SessionId = Session }).Error);
            }

            var due = Fixture.Broker.Clock.GetUtcNow() + Delay;
            _scheduled = [.. Enumerable.Range(0, 3).Select(i => Fixture.Send(
                _path, null, options: new SendOptions { ScheduledEnqueueTime = due, MessageId = $"scheduled {i}", SessionId = Session }))];
        }

        public TransactionFixture Fixture { get; } = new();

        public static async Task<TransactionClient> CreateAsync(TransactionTarget target, int maxDeliveryCount)
        {
            var client = new TransactionClient(target, maxDeliveryCount);
            if (client._receiver.Sessions is { } sessions)
            {
                client._held = BrokerFixture.Require(await sessions.AcceptAsync(Session, TimeSpan.Zero, CancellationToken.None));
            }

            var sink = new RecordingDeliverySink();
            var consumer = BrokerFixture.Require(client._receiver.AddConsumer(sink, new ConsumerOptions(ReceiveMode.PeekLock, client._held)));
            consumer.UpdateCredit((uint)Settled.Length, drain: false);
            client._locked = [.. sink.Deliveries];

            return client;
        }

        /// <summary>Does all operations in a new transaction.</summary>
        public IBrokerTransaction Start()
        {
            var transaction = Fixture.Begin();
            Send(transaction);
            for (var i = 0; i < Settled.Length; i++)
            {
                BrokerFixture.Require(_receiver.Settle(_locked[i].LockToken, CreateSettlement(Settled[i]), transaction));
            }

            if (_held is not null)
            {
                BrokerFixture.Require(_receiver.Sessions!.SetState(Session, new byte[] { 1, 2 }, _held, transaction));
            }

            return transaction;
        }

        /// <summary>Does the operations that have no lock.</summary>
        public void Send(IBrokerTransaction transaction)
        {
            var entity = Fixture.Broker.GetEntity(_path);
            var items = CreateBatch(Fixture, isScheduled: false, hasTimeToLive: true);
            BrokerFixture.Require(entity.EnqueueBatch(items, new long[items.Length], transaction));
            items = [.. CreateBatch(Fixture, isScheduled: true, hasTimeToLive: false).Select(item =>
                new EnqueueItem(item.Message, item.Options with { MessageId = $"later {item.Options.MessageId}" }))];
            BrokerFixture.Require(entity.EnqueueBatch(items, new long[items.Length], transaction));
            BrokerFixture.Require(entity.CancelScheduled(_scheduled, transaction));
            Fixture.SendVia(_path, "target", transaction);
        }

        /// <summary>Everything that a rollback restores.</summary>
        public string Describe()
        {
            var info = Fixture.Entities.GetInfo(_path);
            var stored = string.Join(' ', _others.Append(_receiver).Select(
                entity => $"{entity.GetStoredCount()} {entity.DeadLetterQueue!.GetStoredCount()}"));
            var hasState = _held is not null && _receiver.Sessions!.GetState(Session, _held).State is not null;

            return $"memory {Fixture.Broker.Memory.UsedInBytes}, size {info.SizeInBytes}, stored {stored}, scheduled {info.ScheduledMessageCount}, "
                + $"transfers {info.TransferMessageCount}, locks {_receiver.LockCounts.Locks}, state {hasState}";
        }

        public async Task AssertCommittedAsync(int maxDeliveryCount)
        {
            const int Large = BatchSize / 10;
            var info = Fixture.Entities.GetInfo(_path);
            await Assert.That(info.ScheduledMessageCount).IsEqualTo(BatchSize);
            await Assert.That(info.TransferMessageCount).IsEqualTo(1);
            await Assert.That(_receiver.LockCounts.Locks).IsEqualTo(_held is null ? 0 : 1);

            // With one delivery, the abandoned message moves too, unless there was no memory for that.
            var moved = _receiver.DeadLetterQueue!.GetStoredCount() - Large - 1;
            await Assert.That(moved).IsBetween(0, maxDeliveryCount == 1 ? 1 : 0);
            var kept = BatchSize - Large + 3 - moved;
            await Assert.That(_receiver.GetStoredCount()).IsEqualTo(kept + (_others.Length == 0 ? BatchSize : 0));
            foreach (var other in _others)
            {
                await Assert.That(other.GetStoredCount()).IsEqualTo(BatchSize - Large + Settled.Length);
                await Assert.That(other.DeadLetterQueue!.GetStoredCount()).IsEqualTo(Large);
            }

            if (_held is not null)
            {
                await Assert.That(_receiver.Sessions!.GetState(Session, _held).State!.Value.Length).IsEqualTo(2);
            }
        }

        // Most with a changed message.
        private Settlement CreateSettlement(SettlementKind kind) => new(kind)
        {
            SessionId = _held?.SessionId,
            DeadLetterReason = kind == SettlementKind.DeadLetter ? "reason" : null,
            PropertiesToModify = kind is SettlementKind.Abandon or SettlementKind.Defer
                ? [new PropertyChange("key", IsSystem: false, IsRemoval: false, PropertyValue.FromString("value"))]
                : null,
        };
    }
}
