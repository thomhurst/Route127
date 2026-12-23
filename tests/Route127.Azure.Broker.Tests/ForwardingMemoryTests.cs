using System.Collections.Concurrent;
using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <summary>
/// What forwarded messages reserve and release. Nobody can receive a message that waits to be forwarded, so forwarding has to go on
/// when such messages use the whole budget.
/// </summary>
public class ForwardingMemoryTests
{
    private const long Limit = 1_000_000;

    /// <summary>What one message of <see cref="Create"/> uses in a queue: 100 of them fill the budget.</summary>
    private const int MessageCharge = 10_000;

    private static readonly TimeSpan TestLimit = TimeSpan.FromMinutes(1);

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Source_that_fills_the_budget_is_forwarded(bool requiresSession)
    {
        var fixture = new ForwardingFixture(memoryBudgetInBytes: Limit);
        var target = fixture.CreateQueue(new QueueDescription("target") { RequiresSession = requiresSession });
        var source = fixture.CreateQueue("source", "target");
        Fill(fixture, source);
        await Assert.That(BrokerFixture.Send(source).Code).IsEqualTo(BrokerErrorCode.ServerBusy);

        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(target).Length).IsEqualTo(100);
        await Assert.That(ForwardingFixture.Peek(source)).IsEmpty();

        // Sessions need more memory than the source gives back.
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(
            Limit + (requiresSession ? (100 * MemoryOverhead.SessionMessage) + MemoryOverhead.GetSession("a") : 0));
    }

    [Test]
    public async Task Dead_letters_that_exceed_the_budget_are_forwarded()
    {
        var fixture = new ForwardingFixture(memoryBudgetInBytes: Limit);
        var target = fixture.CreateQueue("target");
        fixture.CreateQueue("source", deadLettersTo: "target");
        fixture.SendAndDeadLetter("source");
        fixture.Broker.Memory.Add(2 * Limit);

        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(target).Single().DeadLetterSource).IsEqualTo("source");
    }

    [Test]
    public async Task Copies_for_subscriptions_stop_above_the_limit_until_receivers_free_memory()
    {
        var fixture = new ForwardingFixture(memoryBudgetInBytes: Limit);
        var copies = fixture.CreateQueue("copies");
        var first = fixture.Subscribe("topic", "first", "copies");
        var second = fixture.Subscribe("topic", "second");
        var source = fixture.CreateQueue("source", "topic");
        Fill(fixture, source);

        // The first subscription passes its copies on to a queue, which counts them on its own. So each message counts twice then.
        fixture.Forward();

        var forwarded = ForwardingFixture.Peek(copies).Length;
        await Assert.That(forwarded).IsBetween(5, 15);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsBetween(Limit, Limit * 110 / 100);
        await Assert.That(ForwardingFixture.Peek(first).Length).IsEqualTo(100 - forwarded);

        // The clock never moves, so only the freed memory lets it go on.
        var received = 0;
        for (var i = 0; i < 1_000 && received < 200; i++)
        {
            received += Drain(copies) + Drain(second);
            fixture.Forward();
        }

        await Assert.That(received).IsEqualTo(200);
        await Assert.That(ForwardingFixture.Peek(first)).IsEmpty();
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Memory_that_is_freed_during_an_attempt_leads_to_another_one_at_once()
    {
        var fixture = new ForwardingFixture(memoryBudgetInBytes: Limit);
        var target = fixture.CreateQueue(new QueueDescription("target") { RequiresDuplicateDetection = true });
        fixture.CreateQueue("source", "target");
        fixture.Send("source", "1", messageId: "1");
        fixture.Broker.Memory.Add(2 * Limit);

        // The destination reads the clock before it reserves, and the forwarder after it was refused.
        fixture.Broker.Timers.OnNextRead = () => fixture.Broker.Timers.OnNextRead = () => fixture.Broker.Memory.Release(2 * Limit);
        await Assert.That(fixture.Forward()).IsGreaterThan(1);

        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(["1"]);
        await Assert.That(fixture.Broker.ConnectionTimers.Created.Any(timer => timer.IsSet)).IsFalse();
    }

    // The first copy fits above the limit and the second does not. Giving the first one back must not count as freed memory.
    [Test]
    public async Task Message_that_needs_too_much_memory_waits_for_the_timer()
    {
        var rules = 0;
        var fixture = new ForwardingFixture(
            ruleCompiler: new FakeRuleCompiler(_ => new BrokerResult<IRuleEvaluator>(default, TopicFixture.Set("Rule", $"{rules++}"))),
            memoryBudgetInBytes: Limit);
        for (var i = 0; i < 5; i++)
        {
            fixture.Subscribe("topic", $"sub-{i}");
            BrokerFixture.Require(fixture.Namespace.CreateRule("topic", $"sub-{i}", new RuleDescription("change", new SqlFilter("fake"))));
        }

        var source = fixture.CreateQueue("source", "topic");
        BrokerFixture.Require(source.Enqueue(new EncodedMessage(new byte[240_000], default), default).Error);
        fixture.Broker.Memory.Add(Limit - fixture.Broker.Memory.UsedInBytes - 10_000);
        var used = fixture.Broker.Memory.UsedInBytes;

        await Assert.That(fixture.Forward()).IsEqualTo(1);

        await Assert.That(fixture.Broker.ConnectionTimers.Created.Single().Wait).IsEqualTo(TimeSpan.FromSeconds(1));
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
        await Assert.That(ForwardingFixture.Peek(source).Length).IsEqualTo(1);
    }

    [Test]
    public async Task Everything_that_forwarded_messages_held_is_released()
    {
        var fixture = new ForwardingFixture();
        fixture.CreateQueue(new QueueDescription("sessions") { RequiresSession = true });
        fixture.CreateQueue(new QueueDescription("disabled") { Status = "SendDisabled" });
        var last = fixture.Subscribe("second", "last");
        var shared = fixture.Subscribe("second", "shared");

        // A dead letter from one topic goes to another one, so its record has a source around a shared payload.
        fixture.Subscribe("first", "sub", deadLettersTo: "second");
        fixture.CreateQueue("source", "sessions", "disabled");
        fixture.CreateQueue("other", "disabled");
        fixture.Send("source", "1", sessionId: "a");
        fixture.Send("source", "2");
        fixture.Send("other", "3");
        fixture.Send("first", "4");
        var (sink, _) = BrokerFixture.Receive(fixture.Get("first/Subscriptions/sub"), credit: 1, ReceiveMode.PeekLock);
        BrokerFixture.Require(fixture.Get("first/Subscriptions/sub").Settle(
            sink.Deliveries.Single().LockToken, new Settlement(SettlementKind.DeadLetter) { DeadLetterReason = "reason" }));
        fixture.Forward();

        // One arrived, one has no session, so that its dead letter failed too, and one failed at once.
        await Assert.That(ForwardingFixture.Peek(fixture.Get("sessions")).Length).IsEqualTo(1);
        await Assert.That(ForwardingFixture.Peek(fixture.GetFailed("source")).Length).IsEqualTo(1);
        await Assert.That(ForwardingFixture.Peek(fixture.GetFailed("other")).Length).IsEqualTo(1);
        await Assert.That(ForwardingFixture.Peek(last).Single().DeadLetterSource).IsEqualTo("first/Subscriptions/sub");
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsGreaterThan(0);

        // By receiving, by moving it once more, and by deleting.
        BrokerFixture.Receive(fixture.GetFailed("source"), credit: 1);
        var (lastSink, _) = BrokerFixture.Receive(last, credit: 1, ReceiveMode.PeekLock);
        BrokerFixture.Require(last.Settle(lastSink.Deliveries.Single().LockToken, new Settlement(SettlementKind.DeadLetter)));
        BrokerFixture.Receive(last.DeadLetterQueue!, credit: 1);
        await Assert.That(ForwardingFixture.Peek(shared).Length).IsEqualTo(1);
        foreach (var queue in (string[])["sessions", "source", "other"])
        {
            BrokerFixture.Require(fixture.Namespace.DeleteQueue(queue));
        }

        BrokerFixture.Require(fixture.Namespace.DeleteTopic("second"));

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    public async Task Failed_transfers_count_once_and_are_released(string via)
    {
        var fixture = new ForwardingFixture();
        fixture.CreateQueue("queue");
        fixture.Broker.CreateTopic("topic");
        var message = fixture.CreateMessage("body");
        BrokerFixture.Require(fixture.Broker.GetEntity(via) is TopicEntity topic
            ? topic.AddTransfer("missing", message, default)
            : fixture.Get(via).AddTransfer("missing", message, default));
        fixture.Forward();

        var failed = fixture.GetFailed(via);
        var bytes = ForwardingFixture.Peek(failed).Single().Message.Bytes.Length;
        await Assert.That(fixture.GetInfo(via).SizeInBytes).IsEqualTo(bytes);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(bytes + StoredMessage.OwnedOverhead);

        BrokerFixture.Receive(failed, credit: 1);

        await Assert.That(fixture.GetInfo(via).SizeInBytes).IsEqualTo(0);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    // The clock for retries never moves, so a wake-up that is missed stops the test.
    [Test]
    public async Task Everything_arrives_once_when_the_budget_is_always_used()
    {
        const int Messages = 5_000;
        var fixture = new ForwardingFixture(runForwarders: true, memoryBudgetInBytes: 200_000);
        fixture.CreateQueue(new QueueDescription("copies") { RequiresDuplicateDetection = true });
        fixture.Subscribe("topic", "first", "copies");
        fixture.Subscribe("topic", "second");
        var source = fixture.CreateQueue("source", "topic");
        var receivers = ((string[])["copies", "topic/Subscriptions/second"]).Select(path =>
        {
            var sink = new NumberSink();
            var consumer = BrokerFixture.Require(fixture.Get(path).AddConsumer(sink, new ConsumerOptions(ReceiveMode.ReceiveAndDelete)));

            return (Sink: sink, Consumer: consumer);
        }).ToArray();

        var sender = Task.Run(() =>
        {
            using var timeout = new CancellationTokenSource(TestLimit);
            for (var i = 0; i < Messages; i++)
            {
                var bytes = new byte[1_000];
                BitConverter.TryWriteBytes(bytes, i);
                SpinWait wait = default;
                while (source.Enqueue(new EncodedMessage(bytes, default), default).Error.Code == BrokerErrorCode.ServerBusy)
                {
                    timeout.Token.ThrowIfCancellationRequested();
                    wait.SpinOnce();
                }
            }
        });
        var receiver = Task.Run(() =>
        {
            using var timeout = new CancellationTokenSource(TestLimit);
            SpinWait wait = default;
            while (receivers.Any(item => item.Sink.Received.Count < Messages))
            {
                timeout.Token.ThrowIfCancellationRequested();
                foreach (var (_, consumer) in receivers)
                {
                    consumer.UpdateCredit(3, drain: false);
                }

                wait.SpinOnce();
            }
        });
        await Task.WhenAll(sender, receiver);

        foreach (var (sink, _) in receivers)
        {
            await Assert.That(sink.Received).IsEquivalentTo(Enumerable.Range(0, Messages), CollectionOrdering.Matching);
        }

        await Assert.That(fixture.Broker.Memory.RefusalCount).IsGreaterThan(0);
    }

    private static EncodedMessage Create() => new(new byte[MessageCharge - StoredMessage.OwnedOverhead], default);

    private static void Fill(ForwardingFixture fixture, MessageEntity source)
    {
        // The id is in the properties too, where a forwarder reads it.
        var message = fixture.Broker.Properties.SetProperties(
            Create(), new FakeMessagePropertyReader(system: new Dictionary<string, PropertyValue> { ["SessionId"] = PropertyValue.FromString("a") }));
        for (var i = 0; i < 100; i++)
        {
            BrokerFixture.Require(source.Enqueue(message, default).Error);
        }
    }

    private static int Drain(MessageEntity entity)
    {
        var (sink, consumer) = BrokerFixture.Receive(entity, credit: 100);
        consumer.Close();

        return sink.Deliveries.Count;
    }

    private sealed class NumberSink : IDeliverySink
    {
        public ConcurrentQueue<int> Received { get; } = new();

        public bool TryDeliver(in OutgoingDelivery delivery)
        {
            Received.Enqueue(BitConverter.ToInt32(delivery.Message.Bytes.Span));

            return true;
        }

        public void OnDrained()
        {
        }

        public void OnClosed(BrokerError reason)
        {
        }
    }
}
