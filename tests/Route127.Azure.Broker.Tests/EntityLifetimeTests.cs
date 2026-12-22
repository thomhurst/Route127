using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <summary>What happens to messages and consumers when their entity is changed, disabled or deleted.</summary>
public class EntityLifetimeTests
{
    private const string SubscriptionPath = "topic/Subscriptions/sub";

    // Microsoft's emulator breaks the subscription: https://github.com/Azure/azure-service-bus-emulator-installer/issues/161
    // Settling the locked message needs https://github.com/thomhurst/Route127/issues/12, so this only ends its lock.
    [Test]
    public async Task Update_of_a_subscription_keeps_its_messages_locks_and_consumers()
    {
        var fixture = CreateEntities();
        var entity = (MessageEntity)fixture.GetEntity(SubscriptionPath);
        BrokerFixture.Send(entity);
        BrokerFixture.Send(entity);
        var (locking, _) = BrokerFixture.Receive(entity, credit: 1, ReceiveMode.PeekLock);

        BrokerFixture.Require(fixture.Namespace.UpdateSubscription(new SubscriptionDescription("topic", "sub")
        {
            LockDuration = TimeSpan.FromSeconds(30), MaxDeliveryCount = 2, DefaultMessageTimeToLive = TimeSpan.FromMinutes(1),
        }));

        await Assert.That(fixture.GetEntity(SubscriptionPath)).IsSameReferenceAs(entity);
        await Assert.That(BrokerFixture.Peek(entity)).IsEquivalentTo([1L, 2L], CollectionOrdering.Matching);
        await Assert.That(fixture.Namespace.GetRuntimeInfo(SubscriptionPath)!.Value.ActiveMessageCount).IsEqualTo(2);

        var (sink, _) = BrokerFixture.Receive(entity, credit: 3);
        await Assert.That(sink.Numbers()).IsEquivalentTo([2L], CollectionOrdering.Matching);
        await Assert.That(entity.TryUnlock(1)).IsTrue();
        BrokerFixture.Send(entity);

        await Assert.That(sink.Numbers()).IsEquivalentTo([2L, 1L, 3L], CollectionOrdering.Matching);
        await Assert.That(locking.ClosedReasons).IsEmpty();
        await Assert.That(sink.ClosedReasons).IsEmpty();
        await Assert.That(fixture.Namespace.GetRuntimeInfo(SubscriptionPath)!.Value.ActiveMessageCount).IsEqualTo(0);
    }

    [Test]
    [Arguments("queue", "Active", true, true)]
    [Arguments("queue", "SendDisabled", false, true)]
    [Arguments("queue", "ReceiveDisabled", true, false)]
    [Arguments("queue", "Disabled", false, false)]
    [Arguments(SubscriptionPath, "Active", true, true)]
    [Arguments(SubscriptionPath, "SendDisabled", false, true)]
    [Arguments(SubscriptionPath, "ReceiveDisabled", true, false)]
    [Arguments(SubscriptionPath, "Disabled", true, false)]
    public async Task Status_applies_at_once_to_old_and_new_consumers(string path, string status, bool canSend, bool canReceive)
    {
        var fixture = CreateEntities();
        var entity = fixture.GetEntity(path);
        var (before, consumer) = BrokerFixture.Receive(entity, credit: 1);
        var (idle, _) = BrokerFixture.Receive(entity, credit: 0);

        SetStatus(fixture, path, status);
        var sent = BrokerFixture.Send(entity);
        var batch = entity.EnqueueBatch([new EnqueueItem(TestMessages.CreateText(), default)], new long[1]);
        var added = entity.AddConsumer(new RecordingDeliverySink(), new ConsumerOptions(ReceiveMode.PeekLock));
        var peeked = entity.Peek(0, sessionId: null, new OutgoingDelivery[1]);
        consumer.UpdateCredit(1, drain: true);

        var receiveError = canReceive ? BrokerErrorCode.None : BrokerErrorCode.EntityDisabled;
        var sendError = canSend ? BrokerErrorCode.None : BrokerErrorCode.EntityDisabled;
        BrokerErrorCode[] closed = canReceive ? [] : [BrokerErrorCode.EntityDisabled];
        await Assert.That((sent.Code, batch.Code)).IsEqualTo((sendError, sendError));
        await Assert.That((added.Error.Code, peeked.Error.Code)).IsEqualTo((receiveError, receiveError));
        await Assert.That(before.ClosedReasons.Select(reason => reason.Code).ToArray()).IsEquivalentTo(closed, CollectionOrdering.Matching);
        await Assert.That(idle.ClosedReasons.Select(reason => reason.Code).ToArray()).IsEquivalentTo(closed, CollectionOrdering.Matching);
        await Assert.That(before.Deliveries.Count).IsEqualTo(canSend && canReceive ? 2 : 0);

        // Management works in every status, and so does the way back. Whatever was accepted is still there.
        SetStatus(fixture, path, "Active");
        BrokerFixture.Send(entity);
        var (after, _) = BrokerFixture.Receive(entity, credit: 10);
        await Assert.That(before.Deliveries.Count + after.Deliveries.Count).IsEqualTo(canSend ? 3 : 1);
        await Assert.That(before.ClosedReasons.Count).IsEqualTo(closed.Length);
    }

    [Test]
    [Arguments("Active", BrokerErrorCode.NotSupported)]
    [Arguments("ReceiveDisabled", BrokerErrorCode.NotSupported)]
    [Arguments("SendDisabled", BrokerErrorCode.EntityDisabled)]
    [Arguments("Disabled", BrokerErrorCode.EntityDisabled)]
    public async Task Topic_refuses_messages_until_publishing_exists(string status, BrokerErrorCode expected)
    {
        var fixture = CreateEntities();
        var topic = fixture.GetEntity("topic");
        BrokerFixture.Require(fixture.Namespace.UpdateTopic(new TopicDescription("topic") { Status = status }));

        await Assert.That(BrokerFixture.Send(topic).Code).IsEqualTo(expected);
        await Assert.That(topic.EnqueueBatch([], []).Code).IsEqualTo(expected);
        await Assert.That(topic.AddConsumer(new RecordingDeliverySink(), default).Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(topic.Peek(0, null, new OutgoingDelivery[1]).Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
    }

    [Test]
    public async Task Entity_that_requires_sessions_refuses_a_consumer_without_one()
    {
        var fixture = new BrokerFixture();
        BrokerFixture.Require(fixture.Namespace.CreateQueue(new QueueDescription("queue") { RequiresSession = true }));

        var result = fixture.GetEntity().AddConsumer(new RecordingDeliverySink(), new ConsumerOptions(ReceiveMode.PeekLock));

        await Assert.That(result.Error.Code).IsEqualTo(BrokerErrorCode.NotSupported);
    }

    [Test]
    [Arguments("queue")]
    [Arguments(SubscriptionPath)]
    [Arguments("topic")]
    public async Task Deletion_closes_consumers_and_fails_later_calls(string path)
    {
        var fixture = CreateEntities();
        var deleted = fixture.GetEntity(path);
        var receivable = fixture.GetEntity(path == "topic" ? SubscriptionPath : path);
        BrokerFixture.Send(receivable);
        BrokerFixture.Send(receivable);
        var (sink, consumer) = BrokerFixture.Receive(receivable, credit: 1, ReceiveMode.PeekLock);
        var (closedSink, closedConsumer) = BrokerFixture.Receive(receivable, credit: 0);
        closedConsumer.Close();

        Delete(fixture, path);
        consumer.UpdateCredit(5, drain: true);
        consumer.NotifyWritable();
        consumer.Close();

        await Assert.That(sink.ClosedReasons.Single()).IsEqualTo(
            new BrokerError(BrokerErrorCode.EntityNotFound, $"The messaging entity '{receivable.Path}' could not be found."));
        await Assert.That(sink.Deliveries.Count).IsEqualTo(1);
        await Assert.That(sink.DrainedCalls).IsEqualTo(0);
        await Assert.That(closedSink.ClosedReasons).IsEmpty();
        await Assert.That(fixture.Broker.TryGetEntity(path, out _)).IsFalse();
        await Assert.That(fixture.Namespace.GetRuntimeInfo(path)).IsNull();
        await Assert.That(((MessageEntity)receivable).SizeInBytes).IsEqualTo(0);
        foreach (var entity in (IMessageEntity[])[deleted, receivable])
        {
            await Assert.That(CallAll(entity).Distinct()).IsEquivalentTo([BrokerErrorCode.EntityNotFound]);
        }
    }

    [Test]
    public async Task Entity_with_the_name_of_a_deleted_one_starts_empty()
    {
        var fixture = CreateEntities();
        var old = fixture.GetEntity();
        BrokerFixture.Send(old);
        Delete(fixture, "queue");
        fixture.CreateQueue();

        var sent = fixture.GetEntity().Enqueue(TestMessages.CreateText(), default);

        await Assert.That(sent.SequenceNumber).IsEqualTo(1);
        await Assert.That(BrokerFixture.Send(old).Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(fixture.Namespace.GetRuntimeInfo("queue")!.Value.ActiveMessageCount).IsEqualTo(1);
    }

    // A sink may call the broker from OnClosed, so no lock may be held. With one, the other thread would never finish.
    [Test]
    [Timeout(30_000)]
    public async Task Sinks_are_told_without_a_lock(CancellationToken ct)
    {
        var fixture = CreateEntities();
        var sink = new CallbackSink(() => Task.Run(
            () =>
            {
                Delete(fixture, "topic");
                fixture.CreateQueue("other");
                return fixture.Broker.TryGetEntity("queue", out _);
            }, ct).Wait(ct));
        BrokerFixture.Require(fixture.GetEntity().AddConsumer(sink, default));

        await Task.Run(() => SetStatus(fixture, "queue", "Disabled"), ct).WaitAsync(ct);

        await Assert.That(sink.Calls).IsEqualTo(1);
        await Assert.That(fixture.Namespace.GetTopic("topic")).IsNull();
    }

    [Test]
    public async Task Only_one_of_several_threads_creates_a_name()
    {
        const int Threads = 8;
        var fixture = new BrokerFixture();
        for (var round = 0; round < 100; round++)
        {
            var name = $"entity{round}";
            using var start = new Barrier(Threads);
            var results = await Task.WhenAll(Enumerable.Range(0, Threads).Select(index => RunOnThread(() =>
            {
                start.SignalAndWait();
                return index % 2 == 0
                    ? fixture.Namespace.CreateQueue(new QueueDescription(name)).Error.Code
                    : fixture.Namespace.CreateTopic(new TopicDescription(name)).Error.Code;
            })));

            await Assert.That(results.Count(code => code == BrokerErrorCode.None)).IsEqualTo(1);
            await Assert.That(results.Count(code => code == BrokerErrorCode.EntityAlreadyExists)).IsEqualTo(Threads - 1);
        }
    }

    [Test]
    public async Task Subscription_is_never_visible_without_a_rule()
    {
        var fixture = new BrokerFixture();
        fixture.CreateTopic();
        using var stop = new CancellationTokenSource();
        var watching = RunOnThread(() =>
        {
            var isComplete = true;
            while (!stop.IsCancellationRequested)
            {
                foreach (var subscription in fixture.Namespace.ListSubscriptions("topic", 0, 10))
                {
                    // The rule is null when the subscription was deleted since.
                    isComplete &= fixture.Namespace.ListRules("topic", subscription.Name, 0, 10).Count == 1
                        || fixture.Namespace.GetSubscription("topic", subscription.Name) is null;
                }
            }

            return isComplete;
        });

        // Every name is used once, so a missing rule cannot come from a deletion that a new creation hides.
        for (var i = 0; i < 2000; i++)
        {
            fixture.CreateSubscription(name: $"sub{i}");
            BrokerFixture.Require(fixture.Namespace.DeleteSubscription("topic", $"sub{i}"));
        }

        await stop.CancelAsync();
        await Assert.That(await watching).IsTrue();
    }

    [Test]
    [Timeout(60_000)]
    public async Task Deletion_during_sends_loses_no_consumer_and_leaks_no_message(CancellationToken ct)
    {
        const int Rounds = 200;
        var fixture = new BrokerFixture();
        fixture.CreateQueue();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var sending = Enumerable.Range(0, 3).Select(_ => RunOnThread(() =>
        {
            var isValid = true;
            while (!stop.IsCancellationRequested)
            {
                if (fixture.Broker.TryGetEntity("queue", out var entity))
                {
                    // Disabled is the state in which the test looks into the new queue.
                    isValid &= BrokerFixture.Send(entity, "old").Code
                        is BrokerErrorCode.None or BrokerErrorCode.EntityNotFound or BrokerErrorCode.EntityDisabled;
                }
            }

            return isValid;
        })).ToArray();

        var closed = 0;
        var leaked = 0;
        for (var round = 0; round < Rounds; round++)
        {
            var old = fixture.GetEntity();
            var (sink, _) = BrokerFixture.Receive(old, credit: 5);

            // The senders are at work when the queue goes away.
            SpinWait.SpinUntil(() => sink.Deliveries.Count > 0 || ct.IsCancellationRequested);
            Delete(fixture, "queue");
            var deliveries = sink.Deliveries.Count;
            closed += sink.ClosedReasons.Count;

            // Disabled for sending, so whatever is in it came from the old one.
            BrokerFixture.Require(fixture.Namespace.CreateQueue(new QueueDescription("queue") { Status = "SendDisabled" }));
            leaked += BrokerFixture.Peek(fixture.GetEntity()).Length + sink.Deliveries.Count - deliveries;
            SetStatus(fixture, "queue", "Active");
        }

        await stop.CancelAsync();
        await Assert.That((await Task.WhenAll(sending)).All(isValid => isValid)).IsTrue();
        await Assert.That(closed).IsEqualTo(Rounds);
        await Assert.That(leaked).IsEqualTo(0);
    }

    private static BrokerFixture CreateEntities()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue();
        fixture.CreateTopic();
        fixture.CreateSubscription();

        return fixture;
    }

    private static void SetStatus(BrokerFixture fixture, string path, string status) => BrokerFixture.Require(path == SubscriptionPath
        ? fixture.Namespace.UpdateSubscription(new SubscriptionDescription("topic", "sub") { Status = status }).Error
        : fixture.Namespace.UpdateQueue(new QueueDescription(path) { Status = status }).Error);

    private static void Delete(BrokerFixture fixture, string path) => BrokerFixture.Require(path switch
    {
        "topic" => fixture.Namespace.DeleteTopic(path),
        SubscriptionPath => fixture.Namespace.DeleteSubscription("topic", "sub"),
        _ => fixture.Namespace.DeleteQueue(path),
    });

    private static BrokerErrorCode[] CallAll(IMessageEntity entity)
    {
        var message = TestMessages.CreateText();
        var transaction = new UnsupportedTransactions().Begin(entity);
        var destination = new OutgoingDelivery[1];

        return
        [
            entity.Enqueue(message, default).Error.Code,
            entity.Enqueue(message, default, transaction).Error.Code,
            entity.EnqueueBatch([new EnqueueItem(message, default)], new long[1]).Code,
            entity.EnqueueTransfer("queue", message, default, transaction).Error.Code,
            entity.CancelScheduled([1]).Code,
            entity.AddConsumer(new RecordingDeliverySink(), default).Error.Code,
            entity.Settle(Guid.NewGuid(), default).Code,
            entity.RenewLock(Guid.NewGuid()).Error.Code,
            entity.Peek(0, null, destination).Error.Code,
            entity.Peek(0, "session", destination).Error.Code,
            entity.ReceiveBySequenceNumber([1], ReceiveMode.PeekLock, null, destination).Error.Code,
            entity.DeleteMessages(1, DateTimeOffset.MaxValue, null).Error.Code,
        ];
    }

    private static Task<T> RunOnThread<T>(Func<T> action) => Task.Factory.StartNew(
        action, TestContext.Current!.Execution.CancellationToken, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private sealed class CallbackSink(Action onClosed) : IDeliverySink
    {
        public int Calls { get; private set; }

        public bool TryDeliver(in OutgoingDelivery delivery) => true;

        public void OnDrained()
        {
        }

        public void OnClosed(BrokerError reason)
        {
            Calls++;
            onClosed();
        }
    }
}
