using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <summary>
/// The rules of https://github.com/thomhurst/Route127/issues/30. <see cref="DedupIndexTests"/> has the history itself. Most tests
/// run against a queue, and against a topic with one subscription.
/// </summary>
public class DuplicateDetectionTests
{
    private static readonly TimeSpan Window = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan Tick = TimeSpan.FromTicks(1);

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task First_message_survives_and_the_duplicate_succeeds(bool isTopic)
    {
        var fixture = new Fixture(isTopic);
        var first = TestMessages.CreateText("first");

        var numbers = new[] { fixture.Send("a", first), fixture.Send("a", TestMessages.CreateText("second")), fixture.Send("b") };

        // The duplicate has a number of its own, which belongs to no message.
        await Assert.That(numbers).IsEquivalentTo([1L, 2L, 3L], CollectionOrdering.Matching);
        await Assert.That(fixture.Stored().Length).IsEqualTo(2);
        await Assert.That(fixture.Stored()[0].Message).IsSameReferenceAs(first);
        await Assert.That(fixture.Stored().Select(message => message.EnqueuedSequenceNumber is 0 ? message.SequenceNumber : message.EnqueuedSequenceNumber))
            .IsEquivalentTo([1L, 3L], CollectionOrdering.Matching);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Id_is_free_when_its_window_ends_and_a_duplicate_does_not_extend_it(bool isTopic)
    {
        var fixture = new Fixture(isTopic);
        fixture.Send("a");

        fixture.Clock.Advance(Window - Tick);
        fixture.Send("a");
        await Assert.That(fixture.Stored().Length).IsEqualTo(1);

        fixture.Clock.Advance(Tick);
        fixture.Send("a");
        await Assert.That(fixture.Stored().Length).IsEqualTo(2);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Id_stays_known_after_the_message_is_gone(bool isTopic)
    {
        var fixture = new Fixture(isTopic);
        fixture.Send("completed");
        fixture.Send("dead-lettered");
        var (sink, consumer) = BrokerFixture.Receive(fixture.Store, credit: 2, ReceiveMode.PeekLock);
        BrokerFixture.Require(fixture.Store.Settle(sink.Deliveries[0].LockToken, new Settlement(SettlementKind.Complete)));
        BrokerFixture.Require(fixture.Store.Settle(sink.Deliveries[1].LockToken, new Settlement(SettlementKind.DeadLetter)));
        consumer.Close();

        fixture.Send("completed");
        fixture.Send("dead-lettered");

        await Assert.That(fixture.Stored()).IsEmpty();
        await Assert.That(TopicFixture.Peek(fixture.Store.DeadLetterQueue!).Length).IsEqualTo(1);
    }

    // Unconfirmed: the comparison with regard to case, and that a message without an id is always stored.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Ids_that_differ_in_case_and_missing_ids_are_no_duplicates(bool isTopic)
    {
        var fixture = new Fixture(isTopic);

        foreach (var id in new[] { "a", "A", null, null, "", "" })
        {
            fixture.Send(id);
        }

        await Assert.That(fixture.Stored().Length).IsEqualTo(6);
        await Assert.That(fixture.Detector.SizeInBytes).IsEqualTo(2 * ChargeOf("a"));
    }

    // Unconfirmed: that only the duplicate is dropped.
    [Test]
    [Arguments(false, 1)]
    [Arguments(true, 1)]
    [Arguments(false, 100)]
    [Arguments(true, 100)]
    public async Task Batch_drops_only_its_duplicates(bool isTopic, int repeats)
    {
        var fixture = new Fixture(isTopic);
        fixture.Send("known");
        EnqueueItem[] items = [.. Enumerable.Repeat<string[]>(["a", "known", "b", "a"], repeats).SelectMany(ids => ids).Select(id => CreateItem(id))];
        var numbers = new long[items.Length];

        BrokerFixture.Require(fixture.Target.EnqueueBatch(items, numbers));

        await Assert.That(fixture.Stored().Select(message => message.Message))
            .IsEquivalentTo([fixture.Stored()[0].Message, items[0].Message, items[2].Message], CollectionOrdering.Matching);
        await Assert.That(numbers).IsEquivalentTo(DeliveryExtensions.Range(2, items.Length + 1), CollectionOrdering.Matching);

        // Each duplicate uses a number too, so the stored messages have a gap where "known" was.
        await Assert.That(fixture.Stored().Select(message => message.EnqueuedSequenceNumber is 0 ? message.SequenceNumber : message.EnqueuedSequenceNumber))
            .IsEquivalentTo([1L, 2L, 4L], CollectionOrdering.Matching);

        // The next batch must not see the marks of this one.
        BrokerFixture.Require(fixture.Target.EnqueueBatch([CreateItem("c"), CreateItem("d"), CreateItem("e"), CreateItem("f")], new long[4]));
        await Assert.That(fixture.Stored().Length).IsEqualTo(7);
    }

    [Test]
    public async Task Message_with_a_large_header_is_dead_lettered_once()
    {
        var fixture = new Fixture(isTopic: false);
        var large = new EnqueueItem(LargeHeaderTests.Create(65_537), new SendOptions { MessageId = "a" });

        BrokerFixture.Require(fixture.Target.Enqueue(large.Message, large.Options).Error);
        BrokerFixture.Require(fixture.Target.Enqueue(large.Message, large.Options).Error);
        BrokerFixture.Require(fixture.Target.EnqueueBatch([large, large], new long[2]));

        await Assert.That(fixture.Stored()).IsEmpty();
        await Assert.That(TopicFixture.Peek(fixture.Store.DeadLetterQueue!).Length).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Refused_send_does_not_record_its_id(bool isTopic)
    {
        var fixture = new Fixture(isTopic);

        // Until https://github.com/thomhurst/Route127/issues/34, a transaction refuses the whole batch.
        await Assert.That(fixture.Target.EnqueueBatch(
            [CreateItem("a"), CreateItem("b")], new long[2], new FakeBrokerTransaction(this)).Code).IsEqualTo(BrokerErrorCode.NotSupported);
        fixture.SetStatus("SendDisabled");
        await Assert.That(fixture.Target.Enqueue(TestMessages.CreateText(), new SendOptions { MessageId = "a" }).Error.Code)
            .IsEqualTo(BrokerErrorCode.EntityDisabled);
        fixture.SetStatus("Active");

        await Assert.That(fixture.Detector.SizeInBytes).IsEqualTo(0);
        fixture.Send("a");
        await Assert.That(fixture.Stored().Length).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Shorter_window_frees_old_ids_and_a_longer_one_keeps_only_the_others(bool isTopic)
    {
        var fixture = new Fixture(isTopic);
        fixture.Send("old");
        fixture.Clock.Advance(TimeSpan.FromSeconds(30));
        fixture.Send("new");

        fixture.SetWindow(TimeSpan.FromSeconds(20));
        fixture.SetWindow(TimeSpan.FromMinutes(5));
        fixture.Clock.Advance(TimeSpan.FromMinutes(5) - Tick);
        fixture.Send("new");
        await Assert.That(fixture.Stored().Length).IsEqualTo(2);
        fixture.Send("old");
        await Assert.That(fixture.Stored().Length).IsEqualTo(3);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Shorter_window_gives_memory_back_without_a_send(bool isTopic)
    {
        var fixture = new Fixture(isTopic);
        fixture.Send("a");

        fixture.SetWindow(TimeSpan.FromSeconds(20));
        fixture.Clock.Advance(TimeSpan.FromSeconds(20));

        await Assert.That(fixture.Detector.SizeInBytes).IsEqualTo(0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Idle_entity_gives_all_memory_back(bool isTopic)
    {
        var fixture = new Fixture(isTopic);
        for (var i = 0; i < 1000; i++)
        {
            fixture.Send($"{i}");
            fixture.Clock.Advance(TimeSpan.FromMilliseconds(10));
        }

        var timer = fixture.Broker.Timers.Created.Single();
        fixture.Clock.Advance(Window);

        // The timer takes the ids of a second together, instead of ringing for each.
        await Assert.That(fixture.Detector.SizeInBytes).IsEqualTo(0);
        await Assert.That(timer.Rings).IsLessThanOrEqualTo(12);
        await Assert.That(timer.IsSet).IsFalse();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Deleted_entity_forgets_its_ids_and_stops_its_timer(bool isTopic)
    {
        var fixture = new Fixture(isTopic);
        fixture.Send("a");
        var timer = fixture.Broker.Timers.Created.Single();
        await Assert.That(timer.IsSet).IsTrue();

        BrokerFixture.Require(isTopic ? fixture.Broker.Namespace.DeleteTopic("entity") : fixture.Broker.Namespace.DeleteQueue("entity"));

        await Assert.That(fixture.Detector.SizeInBytes).IsEqualTo(0);
        await Assert.That(timer.IsSet).IsFalse();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Used_budget_refuses_new_ids_until_old_ones_expire(bool isTopic)
    {
        var fixture = new Fixture(isTopic, memoryBudgetInBytes: 100_000);
        BrokerFixture.Receive(fixture.Store, credit: uint.MaxValue);
        var message = TestMessages.CreateText();
        var count = 0;
        while (fixture.Target.Enqueue(message, new SendOptions { MessageId = $"{count:D8}" }).Error.IsSuccess)
        {
            count++;
        }

        // The messages are gone, so only the ids use the budget.
        var charged = count * ChargeOf($"{0:D8}");
        await Assert.That(fixture.Detector.SizeInBytes).IsEqualTo(charged);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(charged);
        await Assert.That(charged).IsGreaterThan(99_000);

        EnqueueItem[] batch = [CreateItem($"{0:D8}"), CreateItem("new")];
        await Assert.That(fixture.Target.EnqueueBatch(batch, new long[2]).Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        await Assert.That(fixture.Target.Enqueue(message, batch[1].Options).Error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);

        // A known id is still a duplicate, alone and in a batch.
        fixture.Send($"{0:D8}");
        BrokerFixture.Require(fixture.Target.EnqueueBatch([batch[0], CreateItem($"{1:D8}")], new long[2]));
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(charged);

        fixture.Clock.Advance(Window);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
        fixture.Send("new");
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(ChargeOf("new"));
    }

    // The message fits, but its id does not until the send removes the expired one. So both cannot be reserved in one step.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task New_id_takes_the_room_of_an_expired_one(bool isTopic)
    {
        var fixture = new Fixture(isTopic, memoryBudgetInBytes: 50_000);
        BrokerFixture.Receive(fixture.Store, credit: uint.MaxValue);
        var expired = new string('x', 20_000);
        var added = new string('y', 10_000);
        fixture.Send("a");
        var gap = TimeSpan.FromMilliseconds(500);
        fixture.Clock.Advance(gap);
        fixture.Send(expired);

        // The timer removes the first id on time, and then waits a second before it removes the next one.
        fixture.Clock.Advance(Window - gap);
        fixture.Clock.Advance(gap);
        await Assert.That(fixture.Detector.SizeInBytes).IsEqualTo(ChargeOf(expired));

        fixture.Send(added);

        await Assert.That(fixture.Detector.SizeInBytes).IsEqualTo(ChargeOf(added));
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(ChargeOf(added));
        await Assert.That(fixture.Broker.Memory.RefusalCount).IsEqualTo(0);
    }

    // The same for a batch: its messages fit, but its ids only do once the expired one is gone.
    [Test]
    public async Task New_ids_of_a_batch_take_the_room_of_an_expired_one()
    {
        var fixture = new Fixture(isTopic: false, memoryBudgetInBytes: 50_000);
        BrokerFixture.Receive(fixture.Store, credit: uint.MaxValue);
        var expired = new string('x', 20_000);
        string[] added = [new string('y', 5_000), new string('z', 5_000)];
        fixture.Send("a");
        var gap = TimeSpan.FromMilliseconds(500);
        fixture.Clock.Advance(gap);
        fixture.Send(expired);
        fixture.Clock.Advance(Window - gap);
        fixture.Clock.Advance(gap);
        await Assert.That(fixture.Detector.SizeInBytes).IsEqualTo(ChargeOf(expired));

        BrokerFixture.Require(fixture.Target.EnqueueBatch([CreateItem(added[0]), CreateItem(added[1])], new long[2]));

        await Assert.That(fixture.Detector.SizeInBytes).IsEqualTo(added.Sum(ChargeOf));
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(added.Sum(ChargeOf));
        await Assert.That(fixture.Broker.Memory.RefusalCount).IsEqualTo(0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Batch_fits_when_only_its_duplicates_need_more_room(bool isTopic)
    {
        var fixture = new Fixture(isTopic, memoryBudgetInBytes: 100_000);
        fixture.Send("a", new EncodedMessage(new byte[60_000], default));
        var used = fixture.Broker.Memory.UsedInBytes;
        EnqueueItem[] batch =
        [
            new(new EncodedMessage(new byte[60_000], default), new SendOptions { MessageId = "a" }),
            new(new EncodedMessage(new byte[1_000], default), new SendOptions { MessageId = "b" }),
        ];

        BrokerFixture.Require(fixture.Target.EnqueueBatch(batch, new long[2]));

        await Assert.That(fixture.Stored().Length).IsEqualTo(2);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsBetween(used + 1_000, used + 2_000);
    }

    // The messages of the batch fit together, but would leave no room for the id of the second one.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Known_id_in_a_batch_needs_no_memory(bool isTopic)
    {
        var fixture = new Fixture(isTopic, memoryBudgetInBytes: 1_000);
        fixture.Send("a", new EncodedMessage(new byte[1], default));
        var message = new EncodedMessage(new byte[100], default);
        EnqueueItem[] batch =
        [
            new(message, new SendOptions { MessageId = "a" }),
            new(message, new SendOptions { MessageId = "b" }),
        ];

        BrokerFixture.Require(fixture.Target.EnqueueBatch(batch, new long[2]));

        await Assert.That(fixture.Stored().Length).IsEqualTo(2);
        await Assert.That(fixture.Broker.Memory.RefusalCount).IsEqualTo(0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Repeated_id_in_a_batch_needs_no_memory(bool isTopic)
    {
        var fixture = new Fixture(isTopic, memoryBudgetInBytes: 100_000);
        var item = new EnqueueItem(new EncodedMessage(new byte[60_000], default), new SendOptions { MessageId = "a" });

        BrokerFixture.Require(fixture.Target.EnqueueBatch([item, item], new long[2]));

        await Assert.That(fixture.Stored().Length).IsEqualTo(1);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsBetween(60_000, 61_000);

        // A refusal would block every sender until usage is below 90%.
        await Assert.That(fixture.Broker.Memory.RefusalCount).IsEqualTo(0);
    }

    // Between 90% and 100% of the budget, a refusal would block every sender. The sizes are of a duplicate that fits, of one that
    // leaves no room for its id, and of one that does not fit itself.
    [Test]
    [Arguments(false, 300)]
    [Arguments(false, 608)]
    [Arguments(false, 2_000)]
    [Arguments(true, 300)]
    [Arguments(true, 608)]
    [Arguments(true, 2_000)]
    public async Task Accepted_duplicate_does_not_block_other_sends(bool isTopic, int size)
    {
        var fixture = new Fixture(isTopic, memoryBudgetInBytes: 10_000);
        fixture.Send("a", new EncodedMessage(new byte[8_778], default));
        var used = fixture.Broker.Memory.UsedInBytes;
        await Assert.That(used).IsBetween(9_000, 9_300);

        fixture.Send("a", new EncodedMessage(new byte[size], default));

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
        await Assert.That(fixture.Broker.Memory.RefusalCount).IsEqualTo(0);
        fixture.Send("b", new EncodedMessage(new byte[100], default));
        await Assert.That(fixture.Stored().Length).IsEqualTo(2);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Duplicate_and_deletion_give_everything_back(bool isTopic)
    {
        var fixture = new Fixture(isTopic);
        fixture.Send("a");
        var used = fixture.Broker.Memory.UsedInBytes;

        fixture.Send("a");
        BrokerFixture.Require(fixture.Target.EnqueueBatch([CreateItem("a"), CreateItem("a")], new long[2]));
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);

        BrokerFixture.Require(isTopic ? fixture.Broker.Namespace.DeleteTopic("entity") : fixture.Broker.Namespace.DeleteQueue("entity"));
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Parallel_sends_of_one_id_store_one_message(bool isTopic)
    {
        var fixture = new Fixture(isTopic);
        const int Rounds = 500;
        var threads = Enumerable.Range(0, 8).Select(_ => Task.Factory.StartNew(
            () =>
            {
                for (var i = 0; i < Rounds; i++)
                {
                    fixture.Send($"{i}");
                }
            },
            TaskCreationOptions.LongRunning));

        await Task.WhenAll(threads);

        if (isTopic)
        {
            await Assert.That(((TopicEntity)fixture.Target).Size.Bytes).IsEqualTo(fixture.Store.SizeInBytes);
        }

        // A peek returns fewer messages than this.
        var (sink, _) = BrokerFixture.Receive(fixture.Store, credit: 8 * Rounds);
        await Assert.That(sink.Deliveries.Count).IsEqualTo(Rounds);
    }

    [Test]
    public async Task Entity_without_duplicate_detection_stores_every_message()
    {
        var broker = new BrokerFixture();
        broker.CreateQueue();
        var queue = (MessageEntity)broker.GetEntity();

        BrokerFixture.Require(queue.EnqueueBatch([CreateItem("a"), CreateItem("a")], new long[2]));

        await Assert.That(TopicFixture.Peek(queue).Length).IsEqualTo(2);
        await Assert.That(queue.Duplicates).IsNull();
        await Assert.That(broker.Timers.Created).IsEmpty();
    }

    [Test]
    public async Task Topic_evaluates_no_rules_for_a_duplicate_and_gives_one_copy_to_each_subscription()
    {
        var evaluations = 0;
        var fixture = new TopicFixture(change: topic => topic with { RequiresDuplicateDetection = true });
        var first = fixture.Subscribe("first");
        var second = fixture.Subscribe("second", ("r", FakeRuleEvaluator.MatchWhen(_ => ++evaluations > 0)));

        Send(fixture, "a");
        Send(fixture, "a");

        await Assert.That(evaluations).IsEqualTo(1);
        await Assert.That(TopicFixture.Peek(first).Length).IsEqualTo(1);
        await Assert.That(TopicFixture.Peek(second).Length).IsEqualTo(1);
    }

    [Test]
    public async Task Rule_action_that_changes_the_message_id_starts_no_second_check()
    {
        var fixture = new TopicFixture(change: topic => topic with { RequiresDuplicateDetection = true });
        var subscription = fixture.Subscribe("sub", ("a", TopicFixture.Set("MessageId", "same", isSystem: true)));

        Send(fixture, "a");
        Send(fixture, "b");
        Send(fixture, "same");

        await Assert.That(TopicFixture.Peek(subscription).Length).IsEqualTo(3);
    }

    // A retry must succeed also when its original has filled the topic.
    [Test]
    public async Task Full_topic_accepts_a_duplicate_and_does_not_record_what_it_refuses()
    {
        var fixture = new TopicFixture(change: topic => topic with { RequiresDuplicateDetection = true });
        var subscription = fixture.Subscribe("sub");
        var half = TopicFixture.CreateLarge(512);
        var a = new EnqueueItem(half, new SendOptions { MessageId = "a" });
        var b = new EnqueueItem(half, new SendOptions { MessageId = "b" });
        var c = new EnqueueItem(half, new SendOptions { MessageId = "c" });

        // The duplicate in the batch takes no space either.
        BrokerFixture.Require(fixture.Topic.EnqueueBatch([a, b, b], new long[3]));
        BrokerFixture.Require(fixture.Topic.Enqueue(a.Message, a.Options).Error);
        await Assert.That(fixture.Topic.Enqueue(c.Message, c.Options).Error.Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);

        BrokerFixture.Receive(subscription, credit: 1);
        BrokerFixture.Require(fixture.Topic.Enqueue(c.Message, c.Options).Error);
        await Assert.That(TopicFixture.Peek(subscription).Select(message => message.EnqueuedSequenceNumber))
            .IsEquivalentTo([2L, 5L], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Repeated_id_in_a_batch_needs_no_space_and_no_rules()
    {
        var fixture = new TopicFixture(change: topic => topic with { RequiresDuplicateDetection = true });
        var evaluations = 0;
        var subscription = fixture.Subscribe("sub", ("r", FakeRuleEvaluator.MatchWhen(_ =>
        {
            evaluations++;
            return true;
        })));
        var half = TopicFixture.CreateLarge(512);
        var a = new EnqueueItem(half, new SendOptions { MessageId = "a" });
        var b = new EnqueueItem(half, new SendOptions { MessageId = "b" });

        // The topic has room for two of these messages.
        BrokerFixture.Require(fixture.Topic.EnqueueBatch([a, a, b, a, b], new long[5]));

        await Assert.That(evaluations).IsEqualTo(2);
        await Assert.That(TopicFixture.Peek(subscription).Select(message => message.EnqueuedSequenceNumber))
            .IsEquivalentTo([1L, 3L], CollectionOrdering.Matching);

        // A batch that is refused can be repeated, so no id of it is left anywhere.
        EnqueueItem[] next = [new(half, new SendOptions { MessageId = "c" }), new(half, new SendOptions { MessageId = "d" })];
        await Assert.That(fixture.Topic.EnqueueBatch(next, new long[2]).Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        BrokerFixture.Receive(subscription, credit: 2);
        BrokerFixture.Require(fixture.Topic.EnqueueBatch(next, new long[2]));
        await Assert.That(TopicFixture.Peek(subscription).Length).IsEqualTo(2);
    }

    [Test]
    public async Task Message_that_becomes_a_duplicate_during_a_publish_is_dropped_everywhere()
    {
        var fixture = new TopicFixture(change: topic => topic with { RequiresDuplicateDetection = true });
        var isNested = false;
        var first = fixture.Subscribe("first");
        var second = fixture.Subscribe("second", ("r", FakeRuleEvaluator.MatchWhen(_ =>
        {
            if (!isNested)
            {
                isNested = true;
                Send(fixture, "b");
            }

            return true;
        })));
        EnqueueItem[] items = [CreateItem("a"), CreateItem("b"), CreateItem("c")];

        BrokerFixture.Require(fixture.Topic.EnqueueBatch(items, new long[3]));

        // The nested send has number 1, and the batch 2 to 4.
        foreach (var subscription in new[] { first, second })
        {
            await Assert.That(TopicFixture.Peek(subscription).Select(message => message.EnqueuedSequenceNumber))
                .IsEquivalentTo([1L, 2L, 4L], CollectionOrdering.Matching);
        }

        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(first.SizeInBytes);
        BrokerFixture.Receive(first, credit: 3);
        BrokerFixture.Receive(second, credit: 3);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(fixture.Topic.Duplicates!.SizeInBytes);
    }

    [Test]
    public async Task Message_that_becomes_a_duplicate_during_a_publish_gives_the_memory_of_its_sessions_back()
    {
        var fixture = new TopicFixture(change: topic => topic with { RequiresDuplicateDetection = true });
        var item = new EnqueueItem(TestMessages.CreateText(), new SendOptions { MessageId = "a", SessionId = "session" });
        var isNested = false;
        var evaluator = FakeRuleEvaluator.MatchWhen(_ =>
        {
            if (!isNested)
            {
                isNested = true;
                BrokerFixture.Require(fixture.Topic.Enqueue(item.Message, item.Options).Error);
            }

            return true;
        });
        fixture.Subscribe(new SubscriptionDescription("topic", "sessions") { RequiresSession = true }, ("r", evaluator));

        BrokerFixture.Require(fixture.Topic.Enqueue(item.Message, item.Options).Error);
        await Assert.That(isNested).IsTrue();
        BrokerFixture.Require(fixture.Namespace.DeleteSubscription("topic", "sessions"));

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(fixture.Topic.Duplicates!.SizeInBytes);
    }

    // The original arrives on another connection while the rules are evaluated for its repetition, and takes the last space.
    [Test]
    public async Task Message_that_becomes_a_duplicate_during_a_publish_needs_no_space()
    {
        var fixture = new TopicFixture(change: topic => topic with { RequiresDuplicateDetection = true });
        var half = TopicFixture.CreateLarge(512);
        var a = new EnqueueItem(half, new SendOptions { MessageId = "a" });
        var b = new EnqueueItem(half, new SendOptions { MessageId = "b" });
        var c = new EnqueueItem(half, new SendOptions { MessageId = "c" });
        var nested = new Queue<EnqueueItem>();
        var subscription = fixture.Subscribe("sub", ("r", FakeRuleEvaluator.MatchWhen(_ =>
        {
            if (nested.TryDequeue(out var item))
            {
                BrokerFixture.Require(fixture.Topic.Enqueue(item.Message, item.Options).Error);
            }

            return true;
        })));

        // Only one of the two still needs space, and exactly that much is left.
        nested.Enqueue(a);
        BrokerFixture.Require(fixture.Topic.EnqueueBatch([a, b], new long[2]));
        await Assert.That(TopicFixture.Peek(subscription).Length).IsEqualTo(2);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(2 * (long)half.Bytes.Length);

        // The other message of this batch does not fit, so the batch is refused and its id is not remembered.
        BrokerFixture.Receive(subscription, credit: 1);
        var d = new EnqueueItem(half, new SendOptions { MessageId = "d" });
        nested.Enqueue(c);
        await Assert.That(fixture.Topic.EnqueueBatch([c, d], new long[2]).Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(2 * (long)half.Bytes.Length);
        await Assert.That(fixture.Topic.Duplicates!.SizeInBytes).IsEqualTo(3 * ChargeOf("a"));

        // A single message that became a duplicate succeeds although the topic is full.
        BrokerFixture.Receive(subscription, credit: 1);
        nested.Enqueue(d);
        BrokerFixture.Require(fixture.Topic.Enqueue(d.Message, d.Options).Error);
        await Assert.That(TopicFixture.Peek(subscription).Length).IsEqualTo(2);
        BrokerFixture.Receive(subscription, credit: 2);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);

        // Nothing is left of the first tries either.
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(fixture.Topic.Duplicates!.SizeInBytes);
    }

    // The copies of the batch fit, but leave no room for the id of the message that is not a duplicate.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Message_that_becomes_a_duplicate_during_a_publish_leaves_room_for_the_other_ids(bool isDuplicateLast)
    {
        var fixture = new TopicFixture(
            change: topic => topic with { RequiresDuplicateDetection = true }, memoryBudgetInBytes: 1_200);
        var original = new EncodedMessage(new byte[1], default);
        var message = new EncodedMessage(new byte[150], default);
        var a = new EnqueueItem(message, new SendOptions { MessageId = "a" });
        var b = new EnqueueItem(message, new SendOptions { MessageId = "b" });
        var evaluations = 0;
        var subscription = fixture.Subscribe("sub", ("r", FakeRuleEvaluator.MatchWhen(_ =>
        {
            if (++evaluations == 1)
            {
                BrokerFixture.Require(fixture.Topic.Enqueue(original, a.Options).Error);
            }

            return true;
        })));

        BrokerFixture.Require(fixture.Topic.EnqueueBatch(isDuplicateLast ? [b, a] : [a, b], new long[2]));

        // One for the original, two for the first try and one for the second, which no longer has the duplicate.
        await Assert.That(evaluations).IsEqualTo(4);
        await Assert.That(fixture.Broker.Memory.RefusalCount).IsEqualTo(0);
        await Assert.That(TopicFixture.Peek(subscription).Select(delivery => delivery.Message))
            .IsEquivalentTo([original, message], CollectionOrdering.Matching);
        await Assert.That(fixture.Topic.Duplicates!.SizeInBytes).IsEqualTo(ChargeOf("a") + ChargeOf("b"));

        // Nothing is left of the first try.
        BrokerFixture.Receive(subscription, credit: 2);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(fixture.Topic.Duplicates!.SizeInBytes);
    }

    // The first budget has room for the batch but then not for the id of b, and the second has no room for the batch.
    [Test]
    [Arguments(1_100, false)]
    [Arguments(1_100, true)]
    [Arguments(900, false)]
    [Arguments(900, true)]
    public async Task Message_that_becomes_a_duplicate_after_the_lookup_of_a_queue_leaves_room_for_the_others(int budget, bool isDuplicateLast)
    {
        var fixture = new Fixture(isTopic: false, memoryBudgetInBytes: budget);
        var queue = (MessageEntity)fixture.Target;
        var original = new EncodedMessage(new byte[1], default);
        var message = new EncodedMessage(new byte[150], default);
        var a = new EnqueueItem(message, new SendOptions { MessageId = "a" });
        var b = new EnqueueItem(message, new SendOptions { MessageId = "b" });
        var lookups = 0;
        queue.Duplicates!.AfterFind = () =>
        {
            if (++lookups == 1)
            {
                fixture.Send("a", original);
            }
        };

        BrokerFixture.Require(queue.EnqueueBatch(isDuplicateLast ? [b, a] : [a, b], new long[2]));

        await Assert.That(lookups).IsEqualTo(2);
        await Assert.That(fixture.Broker.Memory.RefusalCount).IsEqualTo(0);
        await Assert.That(queue.Duplicates.SizeInBytes).IsEqualTo(ChargeOf("a") + ChargeOf("b"));
        await Assert.That(fixture.Stored().Length).IsEqualTo(2);

        // Nothing is left of the first try.
        BrokerFixture.Receive(queue, credit: 2);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(queue.Duplicates.SizeInBytes);
    }

    // There is room for everything, so the ids are reserved together with the messages, also that of the duplicate.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Message_that_becomes_a_duplicate_after_the_lookup_of_a_queue_gives_its_memory_back(bool isDuplicateLast)
    {
        var fixture = new Fixture(isTopic: false);
        var queue = (MessageEntity)fixture.Target;
        var message = new EncodedMessage(new byte[150], default);
        var a = new EnqueueItem(message, new SendOptions { MessageId = "a" });
        var b = new EnqueueItem(message, new SendOptions { MessageId = "b" });
        fixture.Send("first", message);
        var usedByOne = fixture.Broker.Memory.UsedInBytes - ChargeOf("first");
        var lookups = 0;
        queue.Duplicates!.AfterFind = () =>
        {
            if (++lookups == 1)
            {
                fixture.Send("a", message);
            }
        };

        BrokerFixture.Require(queue.EnqueueBatch(isDuplicateLast ? [b, a] : [a, b], new long[2]));

        // The first try succeeded.
        await Assert.That(lookups).IsEqualTo(1);
        await Assert.That(fixture.Stored().Length).IsEqualTo(3);
        await Assert.That(queue.Duplicates.SizeInBytes).IsEqualTo(ChargeOf("first") + ChargeOf("a") + ChargeOf("b"));
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo((3 * usedByOne) + queue.Duplicates.SizeInBytes);
    }

    [Test]
    public async Task Batch_of_a_queue_that_still_does_not_fit_is_refused_once_and_leaves_nothing_behind()
    {
        var fixture = new Fixture(isTopic: false, memoryBudgetInBytes: 1_100);
        var queue = (MessageEntity)fixture.Target;
        fixture.Send("a", new EncodedMessage(new byte[1], default));
        var used = fixture.Broker.Memory.UsedInBytes;
        var large = new EncodedMessage(new byte[600], default);
        EnqueueItem[] batch = [new(large, new SendOptions { MessageId = "b" }), new(large, new SendOptions { MessageId = "c" })];

        await Assert.That(queue.EnqueueBatch(batch, new long[2]).Code).IsEqualTo(BrokerErrorCode.ServerBusy);

        await Assert.That(fixture.Broker.Memory.RefusalCount).IsEqualTo(1);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
        await Assert.That(queue.Duplicates!.SizeInBytes).IsEqualTo(ChargeOf("a"));
    }

    [Test]
    public async Task Send_that_does_not_fit_leaves_no_timer_behind()
    {
        var fixture = new TopicFixture(change: topic => topic with { RequiresDuplicateDetection = true });
        fixture.Subscribe("sub");
        var tooLarge = TopicFixture.CreateLarge(1025);

        await Assert.That(fixture.Topic.Enqueue(tooLarge, new SendOptions { MessageId = "a" }).Error.Code)
            .IsEqualTo(BrokerErrorCode.QuotaExceeded);

        await Assert.That(fixture.Topic.Duplicates!.SizeInBytes).IsEqualTo(0);
        await Assert.That(fixture.Broker.Timers.Created.Any(timer => timer.IsSet)).IsFalse();
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Scheduled_and_direct_sends_are_checked_against_each_other(bool isTopic, bool isScheduledFirst)
    {
        var fixture = new Fixture(isTopic);
        var time = fixture.Clock.GetUtcNow() + (Window / 2);
        var first = TestMessages.CreateText("first");

        fixture.Send("a", first, isScheduledFirst ? time : null);
        fixture.Send("a", TestMessages.CreateText("second"), isScheduledFirst ? null : time);
        fixture.Clock.Advance(Window / 2);

        var stored = fixture.Stored().Single();
        await Assert.That(stored.Message).IsSameReferenceAs(first);
        await Assert.That(stored.State).IsEqualTo(MessageState.Active);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Scheduled_message_is_checked_when_it_is_sent_and_not_when_it_activates(bool isTopic)
    {
        var fixture = new Fixture(isTopic);
        fixture.Send("a", scheduledTime: fixture.Clock.GetUtcNow() + (Window * 2));
        fixture.Clock.Advance(Window);
        fixture.Send("a");

        fixture.Clock.Advance(Window);

        await Assert.That(fixture.Stored().Select(message => message.State)).IsEquivalentTo([MessageState.Active, MessageState.Active]);
        await Assert.That(fixture.Detector.SizeInBytes).IsEqualTo(0);
    }

    // Unconfirmed: that cancelling does not free the id, and the error for the number of a duplicate.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Cancelling_does_not_free_the_id_and_fails_for_the_number_of_a_duplicate(bool isTopic)
    {
        var fixture = new Fixture(isTopic);
        var time = fixture.Clock.GetUtcNow() + (Window / 2);
        var numbers = new long[2];
        var item = new EnqueueItem(TestMessages.CreateText(), new SendOptions { MessageId = "a", ScheduledEnqueueTime = time });
        BrokerFixture.Require(fixture.Target.EnqueueBatch([item, item], numbers));

        await Assert.That(numbers).IsEquivalentTo([1L, 2L], CollectionOrdering.Matching);
        await Assert.That(fixture.Target.CancelScheduled(numbers).Code).IsEqualTo(BrokerErrorCode.MessageNotFound);
        await Assert.That(fixture.ScheduledCount).IsEqualTo(1);

        BrokerFixture.Require(fixture.Target.CancelScheduled([1]));
        fixture.Send("a");
        fixture.Clock.Advance(Window / 2);
        await Assert.That(fixture.ScheduledCount).IsEqualTo(0);
        await Assert.That(fixture.Stored()).IsEmpty();
    }

    /// <summary>
    /// Sends the same random messages to an entity that looks for duplicates, and those that are not duplicates to one that does
    /// not. Both must store the same messages and count the same bytes, apart from the ids.
    /// </summary>
    [Test]
    [Arguments(false, 1)]
    [Arguments(false, 2)]
    [Arguments(true, 3)]
    [Arguments(true, 4)]
    public async Task Random_sends_count_the_same_as_without_duplicate_detection(bool isTopic, int seed)
    {
        var random = new Random(seed);
        var fixture = new Fixture(isTopic);
        var plain = new BrokerFixture();
        _ = isTopic ? (object)plain.CreateTopic() : plain.CreateQueue();
        if (isTopic)
        {
            foreach (var (broker, topic) in new[] { (fixture.Broker, "entity"), (plain, "topic") })
            {
                BrokerFixture.Require(broker.Namespace.CreateSubscription(new SubscriptionDescription(topic, "other"), null));
            }

            plain.CreateSubscription("topic");
        }

        var plainTarget = plain.GetEntity(isTopic ? "topic" : "queue");
        string[] suffixes = isTopic ? ["/Subscriptions/sub", "/Subscriptions/other"] : [""];
        var stores = suffixes.Select(suffix => fixture.Broker.GetEntity("entity" + suffix)).ToArray();
        var plainStores = suffixes.Select(suffix => plain.GetEntity((isTopic ? "topic" : "queue") + suffix)).ToArray();
        var known = new Dictionary<string, DateTimeOffset>();
        for (var step = 0; step < 300; step++)
        {
            var items = Enumerable.Range(0, random.Next(4) == 0 ? random.Next(2, 20) : 1).Select(_ => new EnqueueItem(
                new EncodedMessage(new byte[random.Next(200)], default),
                new SendOptions { MessageId = random.Next(10) == 0 ? null : $"{new string('x', random.Next(3))}{random.Next(40)}" })).ToArray();
            var now = fixture.Clock.GetUtcNow();
            var unique = items.Where(item => item.Options.MessageId is not { } id || IsNew(id, now)).ToArray();

            var numbers = new long[items.Length];
            BrokerFixture.Require(items.Length == 1
                ? fixture.Target.Enqueue(items[0].Message, items[0].Options).Error
                : fixture.Target.EnqueueBatch(items, numbers));
            BrokerFixture.Require(plainTarget.EnqueueBatch(unique, new long[unique.Length]));

            await Assert.That(fixture.Broker.Memory.UsedInBytes - fixture.Detector.SizeInBytes).IsEqualTo(plain.Memory.UsedInBytes);
            if (random.Next(5) == 0)
            {
                // One subscription can be behind the other, so a payload loses its records at different times.
                var index = random.Next(stores.Length);
                var credit = (uint)random.Next(1, 30);
                var received = BrokerFixture.Receive((MessageEntity)stores[index], credit).Sink.Deliveries.Select(delivery => delivery.Message).ToArray();
                var expected = BrokerFixture.Receive((MessageEntity)plainStores[index], credit).Sink.Deliveries.Select(delivery => delivery.Message).ToArray();
                await Assert.That(received.SequenceEqual(expected)).IsTrue();
            }

            fixture.Clock.Advance(TimeSpan.FromSeconds(random.Next(4)));
        }

        for (var i = 0; i < stores.Length; i++)
        {
            BrokerFixture.Receive((MessageEntity)stores[i], credit: 10_000);
            BrokerFixture.Receive((MessageEntity)plainStores[i], credit: 10_000);
        }

        await Assert.That(plain.Memory.UsedInBytes).IsEqualTo(0);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(fixture.Detector.SizeInBytes);

        bool IsNew(string id, DateTimeOffset now)
        {
            if (known.TryGetValue(id, out var added) && now - added < Window)
            {
                return false;
            }

            known[id] = now;

            return true;
        }
    }

    private static long ChargeOf(string id) => (id.Length * sizeof(char)) + DedupIndex.EntryOverhead;

    private static EnqueueItem CreateItem(string id) => new(TestMessages.CreateText(), new SendOptions { MessageId = id });

    private static void Send(TopicFixture fixture, string id) =>
        BrokerFixture.Require(fixture.Topic.Enqueue(TestMessages.CreateText(), new SendOptions { MessageId = id }).Error);

    /// <summary>A queue, or a topic with one subscription, that detects duplicates.</summary>
    private sealed class Fixture
    {
        private readonly bool _isTopic;

        public Fixture(bool isTopic, long memoryBudgetInBytes = long.MaxValue)
        {
            Broker = new BrokerFixture(memoryBudgetInBytes: memoryBudgetInBytes);
            _isTopic = isTopic;
            if (isTopic)
            {
                BrokerFixture.Require(Broker.Namespace.CreateTopic(
                    new TopicDescription("entity") { RequiresDuplicateDetection = true, DuplicateDetectionHistoryTimeWindow = Window }));
                Broker.CreateSubscription("entity");
            }
            else
            {
                BrokerFixture.Require(Broker.Namespace.CreateQueue(
                    new QueueDescription("entity") { RequiresDuplicateDetection = true, DuplicateDetectionHistoryTimeWindow = Window }));
            }

            Target = Broker.GetEntity("entity");
            Store = (MessageEntity)Broker.GetEntity(isTopic ? "entity/Subscriptions/sub" : "entity");
            Detector = (Target as TopicEntity)?.Duplicates ?? Store.Duplicates!;
        }

        public BrokerFixture Broker { get; }

        public Microsoft.Extensions.Time.Testing.FakeTimeProvider Clock => Broker.Clock;

        /// <summary>Where messages are sent.</summary>
        public IMessageEntity Target { get; }

        /// <summary>Where they are stored.</summary>
        public MessageEntity Store { get; }

        public DuplicateDetector Detector { get; }

        public long Send(string? id, EncodedMessage? message = null, DateTimeOffset? scheduledTime = null)
        {
            var result = Target.Enqueue(
                message ?? TestMessages.CreateText(), new SendOptions { MessageId = id, ScheduledEnqueueTime = scheduledTime });
            BrokerFixture.Require(result.Error);

            return result.SequenceNumber;
        }

        public long ScheduledCount =>
            ((Target as TopicEntity)?.GetRuntimeInfo() ?? Store.GetRuntimeInfo())!.Value.ScheduledMessageCount;

        public OutgoingDelivery[] Stored() => TopicFixture.Peek(Store);

        public void SetWindow(TimeSpan window) => Update(status: null, window);

        public void SetStatus(string status) => Update(status, window: null);

        private void Update(string? status, TimeSpan? window) => BrokerFixture.Require(_isTopic
            ? Broker.Namespace.UpdateTopic(new TopicDescription("entity") { Status = status, DuplicateDetectionHistoryTimeWindow = window }).Error
            : Broker.Namespace.UpdateQueue(new QueueDescription("entity") { Status = status, DuplicateDetectionHistoryTimeWindow = window }).Error);
    }
}
