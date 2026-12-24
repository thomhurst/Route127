using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Azure.Broker.Tests;

/// <summary>What the memory budget and the size of an entity refuse, and that everything that is counted is released.</summary>
public class MemoryBudgetTests
{
    private const long Limit = 1_000_000;

    /// <summary>What one message of <see cref="Create"/> uses in a queue: 100 of them fill the budget.</summary>
    private const int MessageCharge = 10_000;

    [Test]
    public async Task Budget_refuses_from_its_limit_until_usage_is_below_90_percent()
    {
        var budget = new MemoryBudget(1000);

        await Assert.That(budget.TryReserve(1000)).IsTrue();
        await Assert.That(budget.TryReserve(1)).IsFalse();
        budget.RecordRefusal(budget.Refusal.Code);
        budget.Release(100);
        await Assert.That(budget.UsedInBytes).IsEqualTo(900);
        await Assert.That(budget.TryReserve(1)).IsFalse();
        await Assert.That(budget.HasRoom()).IsFalse();

        budget.Release(1);

        await Assert.That(budget.HasRoom()).IsTrue();
        await Assert.That(budget.TryReserve(101)).IsTrue();
        await Assert.That(budget.UsedInBytes).IsEqualTo(1000);
        await Assert.That(budget.RefusalCount).IsEqualTo(2);
    }

    [Test]
    public async Task Failed_reservation_blocks_nothing_until_an_operation_is_refused()
    {
        var budget = new MemoryBudget(1000);
        budget.Add(950);

        await Assert.That(budget.TryReserve(51)).IsFalse();
        budget.RecordRefusal(BrokerErrorCode.QuotaExceeded);
        await Assert.That(budget.TryReserve(1)).IsTrue();
        await Assert.That(budget.RefusalCount).IsEqualTo(0);

        budget.RecordRefusal(BrokerErrorCode.ServerBusy);

        await Assert.That(budget.TryReserve(1)).IsFalse();
        await Assert.That(budget.RefusalCount).IsEqualTo(1);
    }

    // Otherwise a message that was refused could stop another one, which has started to arrive and has room.
    [Test]
    public async Task Rest_of_a_message_can_be_reserved_up_to_the_limit_after_a_refusal()
    {
        var budget = new MemoryBudget(1000);
        budget.Add(950);
        budget.RecordRefusal(BrokerErrorCode.ServerBusy);
        await Assert.That(budget.TryReserve(1)).IsFalse();

        await Assert.That(budget.TryReserveMore(50)).IsTrue();
        await Assert.That(budget.TryReserveMore(1)).IsFalse();
        await Assert.That(budget.UsedInBytes).IsEqualTo(1000);

        budget.Add(1);
        await Assert.That(budget.TryReserveMore(1)).IsFalse();
        await Assert.That(budget.RefusalCount).IsEqualTo(1);
    }

    [Test]
    public async Task Large_forward_can_go_above_the_limit_once()
    {
        var budget = new MemoryBudget(1000);
        budget.Add(1000);

        await Assert.That(budget.TryReserve(500)).IsFalse();
        await Assert.That(budget.TryReserve(1001, new ForwardingCredit(0))).IsFalse();
        await Assert.That(budget.TryReserve(500, new ForwardingCredit(0))).IsTrue();
        await Assert.That(budget.TryReserve(500, new ForwardingCredit(0))).IsFalse();
        await Assert.That(budget.UsedInBytes).IsEqualTo(1500);

        budget.Release(500);

        await Assert.That(budget.TryReserve(500, new ForwardingCredit(0))).IsTrue();
    }

    // What one hop can use at most is where the next one can still start. So each hop adds one message, and no more.
    [Test]
    public async Task Each_hop_can_start_above_what_earlier_hops_use()
    {
        var budget = new MemoryBudget(1000);
        budget.Add(1000);

        for (var hop = 1; hop <= Forwarding.MaxHops; hop++)
        {
            await Assert.That(budget.TryReserve(500, new ForwardingCredit(0, Hop: hop))).IsTrue();
            await Assert.That(budget.TryReserve(500, new ForwardingCredit(0, Hop: hop))).IsFalse();
        }

        await Assert.That(budget.UsedInBytes).IsEqualTo(3000);

        // The room of later hops ends once usage is within the limit.
        budget.Release(2000);
        budget.Add(101);

        await Assert.That(budget.TryReserve(1, new ForwardingCredit(0, Hop: Forwarding.MaxHops))).IsFalse();
        await Assert.That(budget.TryReserve(1)).IsFalse();
    }

    [Test]
    public async Task Room_returns_for_later_hops_first()
    {
        var budget = new MemoryBudget(1000);
        var hops = new List<int>();
        budget.RoomReturned = hops.Add;
        budget.Add(1200);

        budget.Release(50);
        await Assert.That(hops).IsEmpty();

        budget.Release(50);
        await Assert.That(hops).IsEquivalentTo([2, 3, 4]);

        budget.Release(100);
        await Assert.That(hops).IsEquivalentTo([2, 3, 4, 1, 2, 3, 4]);
    }

    // A later hop can be refused after the reservation and before the ceiling is higher.
    [Test]
    public async Task Higher_ceiling_wakes_later_hops()
    {
        var budget = new MemoryBudget(1000);
        var hops = new List<int>();
        budget.RoomReturned = hops.Add;
        budget.Add(1000);

        await Assert.That(budget.TryReserve(500, new ForwardingCredit(0, Hop: 2))).IsTrue();

        await Assert.That(hops).IsEquivalentTo([3, 4]);
    }

    // The first forward raises the ceiling to 1500. The second one starts as soon as usage is within the limit, which is also when the
    // ceiling is reset. Whichever is first, the later hops need a ceiling that is not below what the second one leaves in use.
    [Test]
    public async Task Ceiling_covers_a_forward_that_starts_while_it_is_reset()
    {
        // Without the lock, it took up to about 100 rounds to meet the moment between the check of the usage and the reset.
        for (var round = 0; round < 5_000; round++)
        {
            var budget = new MemoryBudget(1000);
            budget.Add(1000);
            Require(budget.TryReserve(500, new ForwardingCredit(0)));
            using var isTrying = new ManualResetEventSlim();
            var forward = Task.Run(() =>
            {
                var wait = new SpinWait();
                while (!budget.TryReserve(600, new ForwardingCredit(Returned: 100)))
                {
                    isTrying.Set();
                    wait.SpinOnce(sleep1Threshold: -1);
                }

                budget.Release(100);
            });

            isTrying.Wait();
            budget.Release(600);
            await forward;

            await Assert.That(budget.UsedInBytes).IsEqualTo(1400);
            await Assert.That(budget.TryReserve(1, new ForwardingCredit(0, Hop: 2))).IsTrue().Because($"round {round} must leave room");
        }

        static void Require(bool isReserved)
        {
            if (!isReserved)
            {
                throw new InvalidOperationException("The first forward has to succeed.");
            }
        }
    }

    // Messages that were accepted before can take more memory later, and nobody can receive them from a source.
    [Test]
    public async Task Growth_that_is_not_refused_leaves_room_for_every_hop()
    {
        for (var hop = 1; hop <= Forwarding.MaxHops; hop++)
        {
            var budget = new MemoryBudget(1000);
            budget.Add(900);

            budget.AddGrowth(600, 600);

            await Assert.That(budget.TryReserve(1, new ForwardingCredit(0, Hop: hop))).IsTrue();
            budget.Release(1501);
            budget.Add(1500);
            await Assert.That(budget.TryReserve(1, new ForwardingCredit(0, Hop: hop))).IsFalse().Because("the room is gone with the messages");
        }
    }

    // Otherwise, each growth would let one more forward start, and usage would rise with every message that becomes active.
    [Test]
    public async Task Growth_leaves_no_room_for_what_forwards_use()
    {
        var budget = new MemoryBudget(1000);
        budget.Add(1000);
        await Assert.That(budget.TryReserve(800, new ForwardingCredit(0))).IsTrue();

        for (var i = 0; i < 10; i++)
        {
            budget.AddGrowth(10, 10);
            await Assert.That(budget.TryReserve(800, new ForwardingCredit(0))).IsFalse();
        }

        budget.Release(800);
        await Assert.That(budget.TryReserve(800, new ForwardingCredit(0))).IsTrue();
    }

    [Test]
    public async Task Growth_wakes_the_hops_that_can_go_on()
    {
        var budget = new MemoryBudget(1000);
        var hops = new List<int>();
        budget.RoomReturned = hops.Add;

        budget.AddGrowth(1000, 1000);
        await Assert.That(hops).IsEmpty();

        // Later hops can start up to 1100 anyway.
        budget.AddGrowth(50, 50);
        await Assert.That(hops).IsEquivalentTo([1]);

        budget.AddGrowth(100, 100);
        await Assert.That(hops).IsEquivalentTo([1, 1, 2, 3, 4]);
    }

    // The forward and the growth each change the usage and raise the ceiling, and either can be first. The ceiling must cover both, and
    // neither of them twice.
    [Test]
    [Arguments(1000, 0, 1900)]
    [Arguments(1000, 400, 1900)]
    [Arguments(500, 400, 1500)]
    public async Task Ceiling_covers_a_forward_and_growth_at_the_same_time(int before, int returned, int ceiling)
    {
        for (var round = 0; round < 5_000; round++)
        {
            var budget = new MemoryBudget(1000);
            budget.Add(before);
            using var start = new Barrier(2);
            using var timeout = new CancellationTokenSource(TestWait.Limit);
            var growth = Task.Run(() =>
            {
                start.SignalAndWait();
                budget.AddGrowth(400, 400);
            });
            var forward = Task.Run(() =>
            {
                start.SignalAndWait();

                // It can see the usage with the growth before it sees the higher ceiling, and then has to wait.
                var wait = new SpinWait();
                while (!budget.TryReserve(500 + returned, new ForwardingCredit(returned)))
                {
                    timeout.Token.ThrowIfCancellationRequested();
                    wait.SpinOnce(sleep1Threshold: -1);
                }
            });
            await Task.WhenAll(growth, forward);

            // Only now, so that the growth can meet what the source of the forward still holds.
            budget.Release(returned);
            // Growth that comes after the forward raises the 110% where a later hop can start anyway, so the ceiling can be above the usage.
            var used = before + 400 + 500;
            await Assert.That(budget.UsedInBytes).IsEqualTo(used);
            await Assert.That(budget.TryReserve(ceiling - used + 1, new ForwardingCredit(0, Hop: 2))).IsTrue().Because($"round {round} must leave room");
            await Assert.That(budget.TryReserve(1, new ForwardingCredit(0, Hop: 2))).IsFalse().Because($"round {round} must not leave more");
        }
    }

    // Until the source lets go of the message, usage has both what it holds and what the forward has reserved.
    [Test]
    public async Task Growth_before_a_forward_does_not_count_again_with_what_its_source_holds()
    {
        var budget = new MemoryBudget(1000);
        budget.Add(500);
        budget.AddGrowth(400, 400);
        await Assert.That(budget.TryReserve(900, new ForwardingCredit(Returned: 400))).IsTrue();
        budget.Release(400);

        await Assert.That(budget.TryReserve(1, new ForwardingCredit(0, Hop: 2))).IsTrue();
        await Assert.That(budget.TryReserve(1, new ForwardingCredit(0, Hop: 2))).IsFalse();
    }

    // The old message still counts until the caller releases it, but that is not growth.
    [Test]
    public async Task Growth_leaves_room_only_for_the_difference_to_what_is_replaced()
    {
        var budget = new MemoryBudget(1000);
        budget.Add(1100);
        budget.AddGrowth(500, 100);
        budget.Release(400);
        await Assert.That(budget.UsedInBytes).IsEqualTo(1200);

        await Assert.That(budget.TryReserve(1, new ForwardingCredit(0, Hop: 2))).IsTrue();
        await Assert.That(budget.TryReserve(1, new ForwardingCredit(0, Hop: 2))).IsFalse();
        await Assert.That(budget.TryReserve(1, new ForwardingCredit(0))).IsFalse();
    }

    // The answer must not depend on what is in use, or a message would be forwarded or not by chance.
    [Test]
    [Arguments(0, 0)]
    [Arguments(0, 200)]
    [Arguments(1000, 0)]
    [Arguments(1000, 200)]
    public async Task Forward_that_adds_more_than_the_limit_is_too_large(long used, long shared)
    {
        var budget = new MemoryBudget(1000);
        budget.Add(used);
        var credit = new ForwardingCredit(Returned: 300, Reserved: 0, shared);
        var most = 1300 + shared;

        await Assert.That(budget.TryReserve(most + 1, credit)).IsFalse();
        await Assert.That(budget.GetRefusal(most + 1, credit).Code).IsEqualTo(BrokerErrorCode.MessageSizeExceeded);
        await Assert.That(budget.GetRefusal(most, credit)).IsEqualTo(budget.Refusal);
        await Assert.That(budget.GetRefusal(most + 1, credit: null)).IsEqualTo(budget.Refusal);
        await Assert.That(budget.TryReserve(most, credit)).IsTrue();
    }

    [Test]
    public async Task Id_that_makes_a_forward_too_large_is_refused_as_such()
    {
        var charge = DedupIndex.ChargeOf("1");
        var budget = new MemoryBudget(1000);
        var ids = new DuplicateDetector(TimeSpan.FromMinutes(1), TimeProvider.System, new Lock(), budget);
        EnqueueItem[] items = [new(Create(), new SendOptions { MessageId = "1" })];

        var error = ids.Add(items, new bool[1], now: 0, new ForwardingCredit(0, Reserved: 1001 - charge), isReserved: false, out _);

        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.MessageSizeExceeded);
        await Assert.That(budget.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Reservations_of_one_forward_are_judged_together()
    {
        var budget = new MemoryBudget(1000);
        budget.Add(1000);
        var credit = new ForwardingCredit(Returned: 400);

        // The source gives the first one back, and the others are what the forward adds: as much as the limit, but no more.
        await Assert.That(budget.TryReserve(400, credit)).IsTrue();
        await Assert.That(budget.TryReserve(600, credit.Use(400))).IsTrue();
        await Assert.That(budget.TryReserve(401, credit.Use(1000))).IsFalse();
        await Assert.That(budget.TryReserve(400, credit.Use(1000))).IsTrue();
        await Assert.That(budget.UsedInBytes).IsEqualTo(2400);

        // Another forward that has reserved little cannot go on meanwhile, except with what its source gives back.
        await Assert.That(budget.TryReserve(100, credit.Use(400))).IsFalse();
        await Assert.That(budget.TryReserve(300, credit.Use(100))).IsTrue();
    }

    [Test]
    [Arguments(1000)]
    [Arguments(1100)]
    public async Task Budget_has_no_room_at_its_limit_before_a_reservation_fails(long used)
    {
        var budget = new MemoryBudget(1000);
        budget.Add(used);

        await Assert.That(budget.HasRoom()).IsFalse();
        budget.Release(used - 900);
        await Assert.That(budget.HasRoom()).IsFalse();
        budget.Release(1);

        await Assert.That(budget.HasRoom()).IsTrue();
        await Assert.That(budget.RefusalCount).IsEqualTo(2);
    }

    [Test]
    public async Task Reservation_that_is_too_large_does_not_block_smaller_ones()
    {
        var budget = new MemoryBudget(1000);

        await Assert.That(budget.TryReserve(1001)).IsFalse();
        budget.RecordRefusal(BrokerErrorCode.ServerBusy);

        await Assert.That(budget.TryReserve(500)).IsTrue();
    }

    [Test]
    [Arguments(0)]
    [Arguments(-1)]
    public async Task Budget_must_be_positive(long limit) =>
        await Assert.That(() => new MemoryBudget(limit)).Throws<ArgumentOutOfRangeException>();

    [Test]
    public async Task Full_broker_refuses_new_data_and_lets_clients_free_memory()
    {
        var fixture = new BrokerFixture(memoryBudgetInBytes: Limit);
        fixture.CreateQueue();
        fixture.CreateTopic();
        fixture.CreateSubscription();
        var queue = fixture.GetEntity();
        Fill(queue, 100);
        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(Limit);

        await Assert.That(BrokerFixture.Send(queue).Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        await Assert.That(BrokerFixture.Send(fixture.GetEntity("topic")).Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        await Assert.That(queue.EnqueueBatch([new(Create(), default)], new long[1]).Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        await Assert.That(fixture.Memory.RefusalCount).IsEqualTo(3);
        await Assert.That(fixture.Namespace.CreateQueue(new QueueDescription("new")).Error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        await Assert.That(fixture.Namespace.CreateTopic(new TopicDescription("new")).Error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        await Assert.That(fixture.Namespace.CreateSubscription(new SubscriptionDescription("topic", "new"), null).Error.Code)
            .IsEqualTo(BrokerErrorCode.ServerBusy);
        await Assert.That(fixture.Namespace.CreateRule("topic", "sub", new RuleDescription("new", new TrueFilter())).Code)
            .IsEqualTo(BrokerErrorCode.ServerBusy);

        // What exists is still reported as such.
        await Assert.That(fixture.Namespace.CreateQueue(new QueueDescription("queue")).Error.Code)
            .IsEqualTo(BrokerErrorCode.EntityAlreadyExists);

        var (sink, _) = BrokerFixture.Receive(queue, credit: 11, ReceiveMode.PeekLock);
        await Assert.That(BrokerFixture.Peek(queue).Length).IsEqualTo(100);
        await Assert.That(queue.RenewLock(sink.Deliveries[0].LockToken).IsSuccess).IsTrue();
        await Assert.That(Settle(queue, sink.Deliveries[0], SettlementKind.Abandon)).IsEqualTo(BrokerErrorCode.None);

        // A reason makes the message larger, and dead-lettering still works.
        await Assert.That(queue.Settle(
            sink.Deliveries[1].LockToken, new Settlement(SettlementKind.DeadLetter) { DeadLetterReason = "reason" }).IsSuccess).IsTrue();

        // The budget has room again below 90%, so not after 9 or 10 of the messages.
        for (var i = 2; i < 11; i++)
        {
            await Assert.That(BrokerFixture.Send(queue).Code).IsEqualTo(BrokerErrorCode.ServerBusy);
            await Assert.That(Settle(queue, sink.Deliveries[i], SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.None);
        }

        var (last, _) = BrokerFixture.Receive(queue, credit: 2);
        await Assert.That(last.Deliveries.Count).IsEqualTo(2);
        await Assert.That(BrokerFixture.Send(queue).IsSuccess).IsTrue();
        await Assert.That(fixture.Namespace.CreateQueue(new QueueDescription("new")).IsSuccess).IsTrue();
    }

    [Test]
    public async Task Entities_can_be_deleted_when_the_budget_is_used()
    {
        var fixture = new BrokerFixture(memoryBudgetInBytes: Limit);
        fixture.CreateQueue();
        fixture.CreateQueue("other");
        Fill(fixture.GetEntity(), 100);
        await Assert.That(BrokerFixture.Send(fixture.GetEntity("other")).Code).IsEqualTo(BrokerErrorCode.ServerBusy);

        BrokerFixture.Require(fixture.Namespace.DeleteQueue("queue"));

        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(0);
        await Assert.That(BrokerFixture.Send(fixture.GetEntity("other")).IsSuccess).IsTrue();
    }

    [Test]
    public async Task Batch_that_does_not_fit_stores_nothing()
    {
        var fixture = new BrokerFixture(memoryBudgetInBytes: Limit);
        fixture.CreateQueue();
        fixture.CreateTopic();
        fixture.CreateSubscription();
        var queue = fixture.GetEntity();
        Fill(queue, 97);
        var batch = Enumerable.Repeat(new EnqueueItem(Create(), default), 4).ToArray();

        await Assert.That(queue.EnqueueBatch(batch, new long[4]).Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        await Assert.That(fixture.GetEntity("topic").EnqueueBatch(batch, new long[4]).Code).IsEqualTo(BrokerErrorCode.ServerBusy);

        await Assert.That(BrokerFixture.Peek(queue).Length).IsEqualTo(97);
        await Assert.That(BrokerFixture.Peek(fixture.GetEntity("topic/Subscriptions/sub"))).IsEmpty();
        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(97 * MessageCharge);
    }

    [Test]
    public async Task Send_that_the_entity_refuses_gives_its_reservation_back()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue();
        var disabled = fixture.GetEntity();
        BrokerFixture.Require(fixture.Namespace.UpdateQueue(new QueueDescription("queue") { Status = "SendDisabled" }));
        fixture.CreateQueue("deleted");
        var deleted = fixture.GetEntity("deleted");
        BrokerFixture.Require(fixture.Namespace.DeleteQueue("deleted"));
        EnqueueItem[] batch = [new(Create(), default), new(Create(), default)];

        await Assert.That(BrokerFixture.Send(disabled).Code).IsEqualTo(BrokerErrorCode.EntityDisabled);
        await Assert.That(disabled.EnqueueBatch(batch, new long[2]).Code).IsEqualTo(BrokerErrorCode.EntityDisabled);
        await Assert.That(BrokerFixture.Send(deleted).Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(deleted.EnqueueBatch(batch, new long[2]).Code).IsEqualTo(BrokerErrorCode.EntityNotFound);

        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Message_for_ten_subscriptions_counts_its_payload_once()
    {
        var fixture = new TopicFixture();
        var subscriptions = Enumerable.Range(0, 10).Select(i => fixture.Subscribe($"sub-{i}")).ToArray();
        var message = Create();

        fixture.Send(message);

        await Assert.That(fixture.Broker.Memory.UsedInBytes)
            .IsEqualTo(message.Bytes.Length + MemoryOverhead.Payload + (10 * MemoryOverhead.Record));

        foreach (var subscription in subscriptions)
        {
            await Assert.That(fixture.Broker.Memory.UsedInBytes).IsGreaterThan(message.Bytes.Length);
            BrokerFixture.Receive(subscription, credit: 1);
        }

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Copy_that_a_rule_changed_counts_its_own_bytes()
    {
        var fixture = new TopicFixture();
        fixture.Subscribe("unchanged");
        var changed = fixture.Subscribe("changed", ("rule", TopicFixture.Set("Color", "blue")));

        fixture.Send();

        var bytes = TopicFixture.Peek(changed)[0].Message.Bytes.Length + TestMessages.CreateText().Bytes.Length;
        await Assert.That(fixture.Broker.Memory.UsedInBytes)
            .IsEqualTo(bytes + (2 * (MemoryOverhead.Payload + MemoryOverhead.Record)));
    }

    // The subscription cannot offer the copy, because it has no session. The reason for that replaces a longer one that the
    // rule set.
    [Test]
    public async Task Copy_that_a_shorter_reason_makes_smaller_releases_everything()
    {
        var rewriter = new CallbackRewriter();
        rewriter.OnApply = () => rewriter.Result = new EncodedMessage(new byte[rewriter.Calls == 1 ? 1000 : 100], default);
        var fixture = new TopicFixture(rewriter);
        var subscription = fixture.Subscribe(
            new SubscriptionDescription("topic", "sessions") { RequiresSession = true },
            ("rule", TopicFixture.Set("DeadLetterReason", "long")));

        fixture.Send();

        await Assert.That(TopicFixture.Peek(subscription.DeadLetterQueue!).Single().Message.Bytes.Length).IsEqualTo(100);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(100);

        BrokerFixture.Receive(subscription.DeadLetterQueue!, credit: 1);

        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Reservation_that_frees_memory_is_not_refused_when_the_budget_is_used()
    {
        var size = new EntitySize(new MemoryBudget(1000));
        size.Add(1000, 0);
        await Assert.That(size.TryReserve(1, 0, long.MaxValue).Code).IsEqualTo(BrokerErrorCode.ServerBusy);

        BrokerFixture.Require(size.TryReserve(-50, 20, long.MaxValue));

        await Assert.That(size.Bytes).IsEqualTo(950);
        await Assert.That(size.Memory.UsedInBytes).IsEqualTo(970);
    }

    [Test]
    public async Task Topic_that_does_not_fit_in_the_budget_stores_no_copy()
    {
        var message = Create();
        var fixture = new TopicFixture(
            memoryBudgetInBytes: message.Bytes.Length + MemoryOverhead.Payload + (2 * MemoryOverhead.Record) - 1);
        var first = fixture.Subscribe("first");
        fixture.Subscribe("second");

        await Assert.That(fixture.Topic.Enqueue(message, default).Error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);

        await Assert.That(TopicFixture.Peek(first)).IsEmpty();
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);
    }

    [Test]
    public async Task Everything_that_a_queue_held_is_released()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue();
        var queue = fixture.GetEntity();
        var deadLetters = fixture.GetEntity("queue/$DeadLetterQueue");
        Fill(queue, 3);
        BrokerFixture.Require(queue.Enqueue(CreateLargeHeader(), default).Error);
        await Assert.That(BrokerFixture.Peek(deadLetters).Length).IsEqualTo(1);

        var (sink, _) = BrokerFixture.Receive(queue, credit: 3, ReceiveMode.PeekLock);
        await Assert.That(Settle(queue, sink.Deliveries[0], SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(queue.Settle(sink.Deliveries[1].LockToken, new Settlement(SettlementKind.Abandon)
        {
            PropertiesToModify = [new PropertyChange("Color", IsSystem: false, IsRemoval: false, PropertyValue.FromString("blue"))],
        }).IsSuccess).IsTrue();
        await Assert.That(queue.Settle(
            sink.Deliveries[2].LockToken, new Settlement(SettlementKind.DeadLetter) { DeadLetterReason = "reason" }).IsSuccess).IsTrue();

        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(GetStoredCharge(queue) + GetStoredCharge(deadLetters));

        BrokerFixture.Receive(queue, credit: 100);
        BrokerFixture.Receive(deadLetters, credit: 100);

        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Deferred_message_stays_counted_and_can_be_received_when_the_budget_is_used()
    {
        var fixture = new BrokerFixture(memoryBudgetInBytes: Limit);
        fixture.CreateQueue();
        var queue = fixture.GetEntity();
        Fill(queue, 100);
        var (sink, _) = BrokerFixture.Receive(queue, credit: 1, ReceiveMode.PeekLock);

        await Assert.That(Settle(queue, sink.Deliveries[0], SettlementKind.Defer)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(BrokerFixture.Send(queue).Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(Limit);

        long[] numbers = [sink.Deliveries[0].SequenceNumber];
        BrokerFixture.Require(queue.ReceiveBySequenceNumber(numbers, ReceiveMode.ReceiveAndDelete, null, new OutgoingDelivery[1]));

        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(Limit - MessageCharge);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Everything_that_scheduled_messages_held_is_released(bool requiresSession)
    {
        var fixture = new BrokerFixture();
        BrokerFixture.Require(fixture.Namespace.CreateQueue(new QueueDescription("queue") { RequiresSession = requiresSession }));
        var queue = fixture.GetEntity();
        var deadLetters = fixture.GetEntity("queue/$DeadLetterQueue");
        var options = new SendOptions
        {
            SessionId = requiresSession ? "a" : null,
            ScheduledEnqueueTime = fixture.Clock.GetUtcNow().AddMinutes(1),
        };
        var sessionMessage = requiresSession ? MemoryOverhead.SessionMessage : 0;
        var session = requiresSession ? MemoryOverhead.GetSession("a") : 0;
        EnqueueItem[] batch = [new(Create(), options), new(Create(), options), new(CreateLargeHeader(), options)];
        var numbers = new long[3];

        BrokerFixture.Require(queue.EnqueueBatch(batch, numbers));

        // A scheduled message is in its session, also when its header is too large.
        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(GetStoredCharge(queue) + (3 * sessionMessage) + session);

        BrokerFixture.Require(queue.CancelScheduled([numbers[0]]));

        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(GetStoredCharge(queue) + (2 * sessionMessage) + session);

        fixture.Clock.Advance(TimeSpan.FromMinutes(1));

        await Assert.That(BrokerFixture.Peek(queue).Length).IsEqualTo(1);
        await Assert.That(BrokerFixture.Peek(deadLetters).Length).IsEqualTo(1);
        await Assert.That(fixture.Memory.UsedInBytes)
            .IsEqualTo(GetStoredCharge(queue) + GetStoredCharge(deadLetters) + sessionMessage + session);

        BrokerFixture.Require(queue.Enqueue(Create(), options with { ScheduledEnqueueTime = fixture.Clock.GetUtcNow().AddMinutes(1) }).Error);
        BrokerFixture.Require(fixture.Namespace.DeleteQueue("queue"));

        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Scheduled_messages_become_active_and_can_be_cancelled_when_the_budget_is_used()
    {
        var fixture = new BrokerFixture(memoryBudgetInBytes: Limit);
        fixture.CreateQueue();
        var queue = fixture.GetEntity();
        var now = fixture.Clock.GetUtcNow();
        BrokerFixture.Require(queue.Enqueue(Create(), new SendOptions { ScheduledEnqueueTime = now.AddMinutes(1) }).Error);
        var later = queue.Enqueue(Create(), new SendOptions { ScheduledEnqueueTime = now.AddMinutes(2) });
        BrokerFixture.Require(later.Error);
        Fill(queue, 98);

        await Assert.That(queue.Enqueue(Create(), new SendOptions { ScheduledEnqueueTime = now.AddMinutes(1) }).Error.Code)
            .IsEqualTo(BrokerErrorCode.ServerBusy);

        fixture.Clock.Advance(TimeSpan.FromMinutes(1));

        await Assert.That(((MessageEntity)queue).GetRuntimeInfo()!.Value.ScheduledMessageCount).IsEqualTo(1);
        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(Limit);

        BrokerFixture.Require(queue.CancelScheduled([later.SequenceNumber]));

        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(Limit - MessageCharge);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Everything_that_sessions_held_is_released(bool isDeleted)
    {
        var fixture = new BrokerFixture();
        BrokerFixture.Require(fixture.Namespace.CreateQueue(new QueueDescription("queue") { RequiresSession = true }));
        var queue = fixture.GetEntity();
        foreach (var id in (string[])["a", "a", "b"])
        {
            BrokerFixture.Require(queue.Enqueue(Create(), new SendOptions { SessionId = id }).Error);
        }

        // Too large a header keeps a message out of its session.
        BrokerFixture.Require(queue.Enqueue(CreateLargeHeader(), new SendOptions { SessionId = "c" }).Error);
        var sessions = (3 * MemoryOverhead.SessionMessage) + (2 * MemoryOverhead.GetSession("a"));
        await Assert.That(fixture.Memory.UsedInBytes)
            .IsEqualTo(GetStoredCharge(queue) + GetStoredCharge(fixture.GetEntity("queue/$DeadLetterQueue")) + sessions);

        // A session without a message.
        var empty = await AcceptAsync(queue, "empty");
        BrokerFixture.Require(queue.Sessions!.SetState("empty", new byte[100], empty));
        BrokerFixture.Require(queue.Sessions.SetState("empty", new byte[40], empty));
        var held = await AcceptAsync(queue, "a");
        var sink = new RecordingDeliverySink();
        BrokerFixture.Require(queue.AddConsumer(sink, new ConsumerOptions(ReceiveMode.PeekLock, held))).UpdateCredit(2, drain: false);
        await Assert.That(sink.Deliveries.Count).IsEqualTo(2);
        await Assert.That(fixture.Memory.UsedInBytes)
            .IsEqualTo(GetStoredCharge(queue) + GetStoredCharge(fixture.GetEntity("queue/$DeadLetterQueue")) + sessions
                + MemoryOverhead.GetSession("empty") + 40);

        if (isDeleted)
        {
            BrokerFixture.Require(fixture.Namespace.DeleteQueue("queue"));
            await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(0);
            return;
        }

        BrokerFixture.Require(queue.Sessions.SetState("empty", null, empty));
        empty.Release();
        BrokerFixture.Require(queue.Settle(sink.Deliveries[0].LockToken, new Settlement(SettlementKind.Complete)));
        BrokerFixture.Require(queue.Settle(sink.Deliveries[1].LockToken, new Settlement(SettlementKind.DeadLetter)));
        held.Release();
        var other = await AcceptAsync(queue, "b");
        BrokerFixture.Require(queue.AddConsumer(new RecordingDeliverySink(), new ConsumerOptions(ReceiveMode.ReceiveAndDelete, other)))
            .UpdateCredit(1, drain: false);
        other.Release();
        BrokerFixture.Receive(fixture.GetEntity("queue/$DeadLetterQueue"), credit: 100);

        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Topic_with_sessions_and_dead_letters_releases_everything()
    {
        var fixture = new TopicFixture();
        var sessions = fixture.Subscribe(new SubscriptionDescription("topic", "sessions") { RequiresSession = true });
        var plain = fixture.Subscribe("plain");
        fixture.Send(sessionId: "a");
        fixture.Send(sessionId: "a");
        fixture.Send();
        var held = await AcceptAsync(sessions, "a");
        BrokerFixture.Require(sessions.Sessions!.SetState("a", new byte[100], held));

        // The state counts towards the size of the topic.
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(
            100 + TopicFixture.Peek(plain).Sum(copy => copy.Message.Bytes.Length) + sessions.DeadLetterQueue!.SizeInBytes);

        BrokerFixture.Require(fixture.Namespace.DeleteSubscription("topic", "sessions"));
        BrokerFixture.Receive(plain, credit: 100);

        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Larger_session_state_is_refused_when_the_budget_is_used_and_a_smaller_one_is_not()
    {
        var fixture = new BrokerFixture(memoryBudgetInBytes: Limit);
        fixture.CreateQueue("filler");
        BrokerFixture.Require(fixture.Namespace.CreateQueue(new QueueDescription("queue") { RequiresSession = true }));
        var queue = fixture.GetEntity();
        var held = await AcceptAsync(queue, "a");
        BrokerFixture.Require(queue.Sessions!.SetState("a", new byte[100], held));
        while (fixture.GetEntity("filler").Enqueue(Create(), default).Error.IsSuccess)
        {
        }

        var refusals = fixture.Memory.RefusalCount;
        await Assert.That(queue.Sessions.SetState("a", new byte[101], held).Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        await Assert.That(fixture.Memory.RefusalCount).IsEqualTo(refusals + 1);
        await Assert.That(queue.Sessions.GetState("a", held).State!.Value.Length).IsEqualTo(100);
        await Assert.That(queue.Sessions.SetState("a", new byte[100], held).IsSuccess).IsTrue();
        await Assert.That(queue.Sessions.SetState("a", new byte[99], held).IsSuccess).IsTrue();

        // A receiver can always get a session.
        await Assert.That((await queue.Sessions.AcceptAsync("b", TimeSpan.Zero, CancellationToken.None)).IsSuccess).IsTrue();
    }

    [Test]
    public async Task Parallel_senders_never_exceed_the_budget()
    {
        const int Senders = 8;
        var fixture = new BrokerFixture(memoryBudgetInBytes: Limit);
        for (var i = 0; i < Senders; i++)
        {
            fixture.CreateQueue($"queue-{i}");
        }

        var highest = 0L;
        var accepted = 0;
        using var start = new Barrier(Senders);
        await Task.WhenAll(Enumerable.Range(0, Senders).Select(i => Task.Factory.StartNew(
            () =>
            {
                var queue = fixture.GetEntity($"queue-{i}");
                var message = Create();
                start.SignalAndWait();
                for (var sent = 0; sent < 1000; sent++)
                {
                    if (queue.Enqueue(message, default).Error.IsSuccess)
                    {
                        Interlocked.Increment(ref accepted);
                    }

                    InterlockedMax(ref highest, fixture.Memory.UsedInBytes);
                }
            },
            CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)));

        await Assert.That(highest).IsEqualTo(Limit);
        await Assert.That(accepted).IsEqualTo(100);
        await Assert.That(fixture.Memory.RefusalCount).IsEqualTo((Senders * 1000) - 100);
    }

    [Test]
    public async Task Full_queue_refuses_messages_and_another_one_accepts_them()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue();
        fixture.CreateQueue("other");
        var queue = fixture.GetEntity();
        var large = TopicFixture.CreateLarge(megabytes: 256);
        for (var i = 0; i < 4; i++)
        {
            BrokerFixture.Require(queue.Enqueue(large, default).Error);
        }

        await Assert.That(BrokerFixture.Send(queue).Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(queue.EnqueueBatch([new(Create(), default)], new long[1]).Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(BrokerFixture.Send(fixture.GetEntity("other")).IsSuccess).IsTrue();

        // A dead-lettered message still counts, and dead-lettering works in a full queue.
        var (sink, _) = BrokerFixture.Receive(queue, credit: 1, ReceiveMode.PeekLock);
        await Assert.That(Settle(queue, sink.Deliveries[0], SettlementKind.DeadLetter)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(BrokerFixture.Send(queue).Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);

        BrokerFixture.Receive(fixture.GetEntity("queue/$DeadLetterQueue"), credit: 1);

        await Assert.That(BrokerFixture.Send(queue).IsSuccess).IsTrue();
    }

    [Test]
    public async Task Queue_has_room_again_when_its_limit_is_raised()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue();
        var queue = fixture.GetEntity();
        BrokerFixture.Require(queue.Enqueue(TopicFixture.CreateLarge(megabytes: 1024), default).Error);
        await Assert.That(BrokerFixture.Send(queue).Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);

        BrokerFixture.Require(fixture.Namespace.UpdateQueue(new QueueDescription("queue") { MaxSizeInMegabytes = 2048 }));

        await Assert.That(BrokerFixture.Send(queue).IsSuccess).IsTrue();
    }

    [Test]
    public async Task Brokers_have_separate_budgets()
    {
        var full = new BrokerFixture(memoryBudgetInBytes: Limit);
        full.CreateQueue();
        Fill(full.GetEntity(), 100);
        var other = new BrokerFixture(memoryBudgetInBytes: Limit);
        other.CreateQueue();

        await Assert.That(BrokerFixture.Send(full.GetEntity()).Code).IsEqualTo(BrokerErrorCode.ServerBusy);

        await Assert.That(other.Memory.UsedInBytes).IsEqualTo(0);
        await Assert.That(BrokerFixture.Send(other.GetEntity()).IsSuccess).IsTrue();
    }

    private static EncodedMessage Create() => new(new byte[MessageCharge - StoredMessage.OwnedOverhead], default);

    /// <summary>Creates a message whose header says that it is too large.</summary>
    private static EncodedMessage CreateLargeHeader() => new(
        new byte[DeadLettering.MaxHeaderSize + 1],
        new MessageSections { Properties = new SectionRange(0, DeadLettering.MaxHeaderSize + 1) });

    private static void Fill(IMessageEntity entity, int count)
    {
        for (var i = 0; i < count; i++)
        {
            BrokerFixture.Require(entity.Enqueue(Create(), default).Error);
        }
    }

    /// <summary>What the messages of a queue should use, without sessions.</summary>
    private static long GetStoredCharge(IMessageEntity entity)
    {
        var messages = new OutgoingDelivery[100];
        var count = BrokerFixture.Require(entity.Peek(0, sessionId: null, messages));

        return messages[..count].Sum(message => (long)message.Message.Bytes.Length + StoredMessage.OwnedOverhead);
    }

    private static BrokerErrorCode Settle(IMessageEntity entity, in OutgoingDelivery delivery, SettlementKind kind) =>
        entity.Settle(delivery.LockToken, new Settlement(kind)).Code;

    private static async Task<ISessionLock> AcceptAsync(IMessageEntity entity, string sessionId) =>
        BrokerFixture.Require(await entity.Sessions!.AcceptAsync(sessionId, TimeSpan.Zero, CancellationToken.None));

    private static void InterlockedMax(ref long target, long value)
    {
        var current = Interlocked.Read(ref target);
        while (value > current)
        {
            var found = Interlocked.CompareExchange(ref target, value, current);
            if (found == current)
            {
                return;
            }

            current = found;
        }
    }
}
