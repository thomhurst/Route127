using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <summary>Scheduled messages on topics. <see cref="ScheduledMessageTests"/> has the same for queues.</summary>
public class TopicScheduleTests
{
    private static readonly TimeSpan Minute = TimeSpan.FromMinutes(1);

    [Test]
    public async Task Subscriptions_get_the_message_exactly_at_its_time_and_never_see_it_before()
    {
        var fixture = new TopicFixture();
        MessageEntity[] subscriptions = [fixture.Subscribe("a"), fixture.Subscribe("b")];
        var time = Now(fixture) + Minute;
        var message = TestMessages.CreateText();
        var number = Schedule(fixture, time, message);
        fixture.Send();

        fixture.Broker.Clock.Advance(Minute - TimeSpan.FromMilliseconds(1));
        foreach (var subscription in subscriptions)
        {
            await Assert.That(TopicFixture.Peek(subscription).Select(copy => copy.EnqueuedSequenceNumber)).IsEquivalentTo([number + 1]);
            await Assert.That(subscription.GetRuntimeInfo()!.Value.ScheduledMessageCount).IsEqualTo(0);
        }

        fixture.Broker.Clock.Advance(TimeSpan.FromMilliseconds(1));
        foreach (var subscription in subscriptions)
        {
            // The number of the subscription is its own, and that of the topic is new.
            var copy = TopicFixture.Peek(subscription)[^1];
            await Assert.That(copy.Message).IsSameReferenceAs(message);
            await Assert.That((copy.SequenceNumber, copy.EnqueuedSequenceNumber)).IsEqualTo((2L, 3L));
            await Assert.That((copy.State, copy.EnqueuedTime)).IsEqualTo((MessageState.Active, time));
        }
    }

    [Test]
    public async Task Waiting_receiver_gets_the_message_at_its_time()
    {
        var fixture = new TopicFixture();
        var (sink, _) = BrokerFixture.Receive(fixture.Subscribe("sub"), credit: 5);
        Schedule(fixture, Now(fixture) + Minute);
        await Assert.That(sink.Deliveries.Count).IsEqualTo(0);

        fixture.Broker.Clock.Advance(Minute);

        await Assert.That(sink.Deliveries.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Rules_and_subscriptions_of_the_activation_apply()
    {
        var fixture = new TopicFixture();
        var changed = fixture.Subscribe("changed", ("none", FakeRuleEvaluator.MatchNone()));
        var unmatched = fixture.Subscribe("unmatched");
        Schedule(fixture, Now(fixture) + Minute);

        BrokerFixture.Require(fixture.Namespace.CreateRule(
            "topic", "changed", fixture.CreateRule("blue", TopicFixture.Set("Color", "blue"))));
        BrokerFixture.Require(fixture.Namespace.DeleteRule("topic", "unmatched", "$Default"));
        var added = fixture.Subscribe("added");
        fixture.Broker.Clock.Advance(Minute);

        await Assert.That(fixture.Get(TopicFixture.Peek(changed).Single(), "Color")).IsEqualTo("blue");
        await Assert.That(TopicFixture.Peek(unmatched)).IsEmpty();
        await Assert.That(TopicFixture.Peek(added).Length).IsEqualTo(1);
    }

    [Test]
    public async Task Messages_become_active_in_the_order_of_their_times_and_then_of_their_numbers()
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe("sub");
        EncodedMessage[] messages = [.. Enumerable.Range(0, 5).Select(index => TestMessages.CreateText($"{index}"))];
        int[] seconds = [3, 1, 3, 2, 1];
        var now = Now(fixture);
        for (var i = 0; i < messages.Length; i++)
        {
            Schedule(fixture, now.AddSeconds(seconds[i]), messages[i]);
        }

        fixture.Broker.Clock.Advance(TimeSpan.FromSeconds(3));

        var copies = TopicFixture.Peek(subscription);
        await Assert.That(copies.Select(copy => Array.IndexOf(messages, copy.Message)))
            .IsEquivalentTo([1, 4, 3, 0, 2], CollectionOrdering.Matching);
        await Assert.That(copies.Select(copy => (copy.EnqueuedTime - now).Seconds)).IsEquivalentTo([1, 1, 2, 3, 3], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Batch_can_mix_scheduled_and_other_messages()
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe("sub");
        var scheduled = new SendOptions { ScheduledEnqueueTime = Now(fixture) + Minute };
        var past = new SendOptions { ScheduledEnqueueTime = Now(fixture) };
        var message = TestMessages.CreateText();
        var numbers = new long[4];

        BrokerFixture.Require(fixture.Topic.EnqueueBatch(
            [new(message, scheduled), new(message, default), new(message, scheduled), new(message, past)], numbers));

        await Assert.That(numbers).IsEquivalentTo([1L, 2L, 3L, 4L], CollectionOrdering.Matching);
        await Assert.That(GetTopicNumbers(subscription)).IsEquivalentTo([2L, 4L], CollectionOrdering.Matching);
        fixture.Broker.Clock.Advance(Minute);
        await Assert.That(GetTopicNumbers(subscription)).IsEquivalentTo([2L, 4L, 5L, 6L], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Many_due_messages_all_become_active_in_one_ring_and_in_order()
    {
        const int Count = 1000;
        var fixture = new TopicFixture();
        var (sink, _) = BrokerFixture.Receive(fixture.Subscribe("sub"), credit: Count);
        var messages = Enumerable.Range(0, Count).Select(_ => TestMessages.CreateText()).ToArray();
        foreach (var message in messages)
        {
            Schedule(fixture, Now(fixture) + Minute, message);
        }

        fixture.Broker.Clock.Advance(Minute);

        await Assert.That(sink.Deliveries.Select(delivery => delivery.Message).SequenceEqual(messages)).IsTrue();
        await Assert.That(fixture.Topic.GetRuntimeInfo()!.Value.ScheduledMessageCount).IsEqualTo(0);
        await Assert.That(fixture.Broker.Timers.Created.Single().IsSet).IsFalse();
    }

    [Test]
    public async Task Topic_counts_its_scheduled_messages_and_their_size()
    {
        var fixture = new TopicFixture();
        var number = Schedule(fixture, Now(fixture) + Minute, TestMessages.CreateText("45678"));
        Schedule(fixture, Now(fixture) + Minute, TestMessages.CreateText("123"));

        var before = fixture.Topic.GetRuntimeInfo()!.Value;
        BrokerFixture.Require(fixture.Topic.CancelScheduled([number]));
        var after = fixture.Topic.GetRuntimeInfo()!.Value;
        fixture.Broker.Clock.Advance(Minute);
        var end = fixture.Topic.GetRuntimeInfo()!.Value;

        await Assert.That((before.ActiveMessageCount, before.ScheduledMessageCount, before.SizeInBytes)).IsEqualTo((0L, 2L, 8L));
        await Assert.That((after.ScheduledMessageCount, after.SizeInBytes)).IsEqualTo((1L, 3L));

        // There is no subscription that could keep it.
        await Assert.That((end.ScheduledMessageCount, end.SizeInBytes)).IsEqualTo((0L, 0L));
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Cancelled_message_reaches_no_subscription()
    {
        var fixture = new TopicFixture();
        MessageEntity[] subscriptions = [fixture.Subscribe("a"), fixture.Subscribe("b")];
        var time = Now(fixture) + Minute;
        long[] numbers = [Schedule(fixture, time), Schedule(fixture, time), Schedule(fixture, time)];

        // A number that occurs twice counts once.
        BrokerFixture.Require(fixture.Topic.CancelScheduled([numbers[2], numbers[0], numbers[2]]));
        fixture.Broker.Clock.Advance(Minute);

        foreach (var subscription in subscriptions)
        {
            await Assert.That(GetTopicNumbers(subscription)).IsEquivalentTo([4L]);
        }
    }

    // Unconfirmed: the error, and that one bad number cancels nothing. See docs/compatibility.md.
    [Test]
    public async Task Cancel_with_a_number_that_is_not_scheduled_cancels_nothing()
    {
        var fixture = new TopicFixture();
        var active = fixture.Send();
        await Assert.That(fixture.Topic.CancelScheduled([active]).Code).IsEqualTo(BrokerErrorCode.MessageNotFound);
        var activated = Schedule(fixture, Now(fixture) + Minute);
        fixture.Broker.Clock.Advance(Minute);
        var waiting = Schedule(fixture, Now(fixture) + Minute);

        foreach (var number in new[] { active, activated, activated + 1, waiting + 1, 0, -1, long.MaxValue })
        {
            await Assert.That(fixture.Topic.CancelScheduled([waiting, number]).Code).IsEqualTo(BrokerErrorCode.MessageNotFound);
        }

        await Assert.That(fixture.Topic.GetRuntimeInfo()!.Value.ScheduledMessageCount).IsEqualTo(1);
        BrokerFixture.Require(fixture.Topic.CancelScheduled([waiting]));
        await Assert.That(fixture.Topic.CancelScheduled([waiting]).Code).IsEqualTo(BrokerErrorCode.MessageNotFound);
    }

    [Test]
    public async Task Cancel_needs_a_number_and_a_topic_that_accepts_messages()
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe("sub");
        var number = Schedule(fixture, Now(fixture) + Minute);

        await Assert.That(fixture.Topic.CancelScheduled([]).Code).IsEqualTo(BrokerErrorCode.InvalidArgument);
        BrokerFixture.Require(fixture.Namespace.UpdateTopic(new TopicDescription("topic") { Status = "SendDisabled" }));
        await Assert.That(fixture.Topic.CancelScheduled([number]).Code).IsEqualTo(BrokerErrorCode.EntityDisabled);

        // The message was accepted before the change.
        fixture.Broker.Clock.Advance(Minute);
        await Assert.That(TopicFixture.Peek(subscription).Length).IsEqualTo(1);
    }

    // The rules are evaluated without a lock, so other calls come in between.
    [Test]
    public async Task Message_whose_rules_are_being_evaluated_cannot_be_cancelled()
    {
        var fixture = new TopicFixture();
        long number = 0;
        var error = default(BrokerError);
        var subscription = fixture.Subscribe("sub", ("a", new FakeRuleEvaluator(_ =>
        {
            error = fixture.Topic.CancelScheduled([number]);
            return new RuleEvaluation(RuleOutcome.Match, null, null);
        })));
        number = Schedule(fixture, Now(fixture) + Minute);

        fixture.Broker.Clock.Advance(Minute);

        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.MessageNotFound);
        await Assert.That(TopicFixture.Peek(subscription).Length).IsEqualTo(1);
    }

    [Test]
    public async Task Timer_that_rings_during_an_activation_leaves_its_messages_to_it()
    {
        var fixture = new TopicFixture();
        var now = Now(fixture);
        var cancelled = 0L;
        var isFirst = true;
        var subscription = fixture.Subscribe("sub", ("a", new FakeRuleEvaluator(_ =>
        {
            if (isFirst)
            {
                // The cancel sets the timer to the time of the second message, and the clock rings it at once.
                isFirst = false;
                BrokerFixture.Require(fixture.Topic.CancelScheduled([cancelled]));
                fixture.Broker.Clock.Advance(Minute);
            }

            return new RuleEvaluation(RuleOutcome.Match, null, null);
        })));
        EncodedMessage[] messages = [TestMessages.CreateText("1"), TestMessages.CreateText("2")];
        Schedule(fixture, now + Minute, messages[0]);
        Schedule(fixture, now + (Minute * 2), messages[1]);
        cancelled = Schedule(fixture, now + (Minute * 1.5));

        fixture.Broker.Clock.Advance(Minute);

        await Assert.That(TopicFixture.Peek(subscription).Select(copy => copy.Message)).IsEquivalentTo(messages, CollectionOrdering.Matching);
        await Assert.That(fixture.Broker.Timers.Created.Single().IsSet).IsFalse();

        // The next activation is not blocked.
        Schedule(fixture, Now(fixture) + Minute);
        fixture.Broker.Clock.Advance(Minute);
        await Assert.That(TopicFixture.Peek(subscription).Length).IsEqualTo(3);
    }

    [Test]
    public async Task Exactly_one_of_a_cancel_and_the_activation_wins()
    {
        var wins = 0;
        for (var round = 0; round < 300; round++)
        {
            var fixture = new TopicFixture();
            var subscription = fixture.Subscribe("sub");
            var number = Schedule(fixture, Now(fixture) + Minute);
            using var start = new Barrier(2);

            var cancel = Task.Run(() =>
            {
                start.SignalAndWait();
                return fixture.Topic.CancelScheduled([number]);
            });
            start.SignalAndWait();
            fixture.Broker.Clock.Advance(Minute);
            var error = await cancel;

            wins += error.IsSuccess ? 1 : 0;
            await Assert.That(TopicFixture.Peek(subscription).Length).IsEqualTo(error.IsSuccess ? 0 : 1);
            await Assert.That(error.Code).IsEqualTo(error.IsSuccess ? BrokerErrorCode.None : BrokerErrorCode.MessageNotFound);
        }

        TestContext.Current!.Output.WriteLine($"The cancel won {wins} of 300 rounds.");
    }

    [Test]
    public async Task Timer_exists_and_is_set_only_while_something_is_scheduled()
    {
        var fixture = new TopicFixture();
        fixture.Send();
        await Assert.That(fixture.Broker.Timers.Created).IsEmpty();

        var late = Schedule(fixture, Now(fixture) + (Minute * 2));
        var early = Schedule(fixture, Now(fixture) + Minute);
        var timer = fixture.Broker.Timers.Created.Single();
        await Assert.That(timer.Wait).IsEqualTo(Minute);

        BrokerFixture.Require(fixture.Topic.CancelScheduled([early]));
        await Assert.That(timer.Wait).IsEqualTo(Minute * 2);
        BrokerFixture.Require(fixture.Topic.CancelScheduled([late]));
        await Assert.That(timer.IsSet).IsFalse();

        Schedule(fixture, Now(fixture) + Minute);
        await Assert.That(timer.IsSet).IsTrue();
        fixture.Broker.Clock.Advance(Minute);
        await Assert.That((timer.IsSet, timer.Rings)).IsEqualTo((false, 1));
    }

    [Test]
    public async Task Deleting_the_topic_turns_the_timer_off_and_forgets_the_messages()
    {
        var fixture = new TopicFixture();
        fixture.Subscribe("sub");
        var number = Schedule(fixture, Now(fixture) + Minute, sessionId: "session");

        BrokerFixture.Require(fixture.Namespace.DeleteTopic("topic"));

        await Assert.That(fixture.Broker.Timers.Created.Single().IsSet).IsFalse();
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
        await Assert.That(fixture.Topic.CancelScheduled([number]).Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
    }

    [Test]
    public async Task Topic_that_is_deleted_during_an_activation_keeps_nothing()
    {
        var fixture = new TopicFixture();
        fixture.Subscribe("sub", ("a", new FakeRuleEvaluator(_ =>
        {
            BrokerFixture.Require(fixture.Namespace.DeleteTopic("topic"));
            return new RuleEvaluation(RuleOutcome.Match, null, null);
        })));
        Schedule(fixture, Now(fixture) + Minute);

        fixture.Broker.Clock.Advance(Minute);

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
        await Assert.That(fixture.Broker.Timers.Created.All(timer => !timer.IsSet)).IsTrue();
    }

    [Test]
    public async Task Cancelled_messages_leave_no_memory_behind()
    {
        const int Count = 100_000;
        var fixture = new TopicFixture();
        var message = TestMessages.CreateText();
        Schedule(fixture, Now(fixture).AddDays(1), message);
        var used = fixture.Broker.Memory.UsedInBytes;
        var numbers = new long[Count];
        for (var i = 0; i < Count; i++)
        {
            numbers[i] = Schedule(fixture, Now(fixture).AddSeconds(1 + (i % 1000)), message);
        }

        await Assert.That(fixture.Topic.ScheduleCapacity.Messages).IsGreaterThan(Count);
        foreach (var chunk in numbers.Chunk(100))
        {
            BrokerFixture.Require(fixture.Topic.CancelScheduled(chunk));
        }

        await Assert.That(fixture.Topic.ScheduleCapacity.Messages).IsLessThanOrEqualTo(2048);
        await Assert.That(fixture.Topic.ScheduleCapacity.Times).IsLessThanOrEqualTo(2048);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
    }

    // The messages were accepted before, and all copies share the message that is already counted.
    [Test]
    public async Task Messages_become_active_when_the_topic_and_the_budget_are_full()
    {
        const int Megabyte = 1024 * 1024;
        var fixture = new TopicFixture(memoryBudgetInBytes: 1025L * Megabyte);
        MessageEntity[] subscriptions = [fixture.Subscribe("a"), fixture.Subscribe("b")];
        var large = TopicFixture.CreateLarge(512);
        Schedule(fixture, Now(fixture) + Minute, large);
        Schedule(fixture, Now(fixture) + Minute, large);
        await Assert.That(fixture.Topic.Enqueue(large, new SendOptions { ScheduledEnqueueTime = Now(fixture) + Minute }).Error.Code)
            .IsEqualTo(BrokerErrorCode.QuotaExceeded);

        fixture.Broker.Clock.Advance(Minute);

        await Assert.That(subscriptions.Select(subscription => TopicFixture.Peek(subscription).Length)).IsEquivalentTo([2, 2]);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(1024L * Megabyte);
    }

    // Unconfirmed: that changed copies can exceed the limit.
    [Test]
    public async Task Changed_copies_of_an_accepted_message_can_exceed_the_limit()
    {
        var rewriter = new CallbackRewriter { Result = TopicFixture.CreateLarge(600) };
        var fixture = new TopicFixture(rewriter);
        MessageEntity[] subscriptions =
            [fixture.Subscribe("a", ("a", TopicFixture.Set("Color", "blue"))), fixture.Subscribe("b", ("b", TopicFixture.Set("Color", "red")))];
        Schedule(fixture, Now(fixture) + Minute);

        fixture.Broker.Clock.Advance(Minute);

        await Assert.That(subscriptions.Select(subscription => TopicFixture.Peek(subscription).Length)).IsEquivalentTo([1, 1]);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(1200L * 1024 * 1024);
        await AssertEverythingIsReleasedAsync(fixture);
    }

    [Test]
    public async Task Charge_moves_from_the_topic_to_the_copies()
    {
        var fixture = new TopicFixture();
        MessageEntity[] subscriptions = [fixture.Subscribe("a"), fixture.Subscribe("b")];
        var message = TestMessages.CreateText();
        var size = message.Bytes.Length;
        Schedule(fixture, Now(fixture) + Minute, message, "session");
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(size + MemoryOverhead.GetHeldMessage("session"));

        fixture.Broker.Clock.Advance(Minute);

        await Assert.That(fixture.Broker.Memory.UsedInBytes)
            .IsEqualTo(size + MemoryOverhead.Payload + (subscriptions.Length * MemoryOverhead.Record));
        await AssertEverythingIsReleasedAsync(fixture);
    }

    [Test]
    public async Task Session_message_gets_into_its_session_at_its_time()
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe(new SubscriptionDescription("topic", "sub") { RequiresSession = true });
        Schedule(fixture, Now(fixture) + Minute, sessionId: "session");
        Schedule(fixture, Now(fixture) + Minute);

        fixture.Broker.Clock.Advance(Minute);

        var destination = new OutgoingDelivery[5];
        await Assert.That(BrokerFixture.Require(subscription.Peek(0, "session", destination))).IsEqualTo(1);
        var dead = TopicFixture.Peek(subscription.DeadLetterQueue!).Single();
        await Assert.That(fixture.Get(dead, "DeadLetterReason")).IsEqualTo("Session ID is null");
        await Assert.That(dead.EnqueuedTime).IsEqualTo(Now(fixture));
        await AssertEverythingIsReleasedAsync(fixture);
    }

    [Test]
    public async Task Message_with_a_large_header_is_dead_lettered_at_its_time()
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe("sub");
        Schedule(fixture, Now(fixture) + Minute, TestMessages.Create(new byte[DeadLettering.MaxHeaderSize + 1], [], [], [], [1]));
        await Assert.That(TopicFixture.Peek(subscription.DeadLetterQueue!)).IsEmpty();

        fixture.Broker.Clock.Advance(Minute);

        await Assert.That(TopicFixture.Peek(subscription)).IsEmpty();
        await Assert.That(fixture.Get(TopicFixture.Peek(subscription.DeadLetterQueue!).Single(), "DeadLetterReason"))
            .IsEqualTo("HeaderSizeExceeded");
    }

    // A sender would get the exception. Here it would end the process.
    [Test]
    public async Task Rule_that_throws_counts_as_failing_and_costs_the_others_nothing()
    {
        var fixture = new TopicFixture();
        var failing = fixture.Subscribe("failing", ("a", new FakeRuleEvaluator(_ => throw new InvalidOperationException("bug"))));
        var other = fixture.Subscribe("other");
        Schedule(fixture, Now(fixture) + Minute);

        fixture.Broker.Clock.Advance(Minute);

        var dead = TopicFixture.Peek(failing.DeadLetterQueue!).Single();
        await Assert.That(fixture.Get(dead, "DeadLetterReason")).IsEqualTo("FilterException");
        await Assert.That(fixture.Get(dead, "DeadLetterErrorDescription")).IsEqualTo("Rule 'a': bug");
        await Assert.That(TopicFixture.Peek(other).Length).IsEqualTo(1);
    }

    // With the system clock the exception ends the process. Another clock can handle it, and the topic then has to go on.
    [Test]
    public async Task Defect_during_an_activation_does_not_block_the_next_one()
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe("sub");
        var consumer = BrokerFixture.Require(subscription.AddConsumer(new DefectiveSink(), new ConsumerOptions(ReceiveMode.ReceiveAndDelete)));
        consumer.UpdateCredit(1, drain: false);
        EncodedMessage[] messages = [TestMessages.CreateText("1"), TestMessages.CreateText("2")];
        Schedule(fixture, Now(fixture) + Minute, messages[0]);
        Schedule(fixture, Now(fixture) + (Minute * 2), messages[1]);

        var exceptions = new List<Exception>();
        fixture.Broker.Timers.OnException = exceptions.Add;

        fixture.Broker.Clock.Advance(Minute);
        await Assert.That(exceptions.Single()).IsTypeOf<InvalidOperationException>();
        consumer.Close();
        fixture.Broker.Clock.Advance(Minute);

        await Assert.That(TopicFixture.Peek(subscription).Select(copy => copy.Message)).IsEquivalentTo(messages, CollectionOrdering.Matching);
        await AssertEverythingIsReleasedAsync(fixture);
    }

    [Test]
    [Arguments(null, 60)]
    [Arguments(30, 30)]
    [Arguments(90, 60)]
    public async Task Time_to_live_starts_at_the_scheduled_time_in_each_subscription(int? own, int expected)
    {
        var fixture = new TopicFixture();
        MessageEntity[] subscriptions =
        [
            fixture.Subscribe(new SubscriptionDescription("topic", "a") { DefaultMessageTimeToLive = Minute }),
            fixture.Subscribe(new SubscriptionDescription("topic", "b") { DefaultMessageTimeToLive = Minute }),
        ];
        foreach (var subscription in subscriptions)
        {
            // Expired messages are only removed while somebody listens.
            BrokerFixture.Receive(subscription, credit: 0);
        }

        var time = Now(fixture).AddHours(1);
        Schedule(fixture, time, timeToLive: own is { } seconds ? TimeSpan.FromSeconds(seconds) : null);

        fixture.Broker.Clock.Advance(TimeSpan.FromHours(1) + TimeSpan.FromSeconds(expected) - TimeSpan.FromMilliseconds(1));
        foreach (var subscription in subscriptions)
        {
            await Assert.That(TopicFixture.Peek(subscription).Single().EnqueuedTime).IsEqualTo(time);
        }

        fixture.Broker.Clock.Advance(TimeSpan.FromMilliseconds(1));
        foreach (var subscription in subscriptions)
        {
            await Assert.That(TopicFixture.Peek(subscription)).IsEmpty();
        }

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
        await AssertEverythingIsReleasedAsync(fixture);
    }

    [Test]
    public async Task Time_to_live_that_a_rule_sets_starts_at_the_scheduled_time()
    {
        var fixture = new TopicFixture();
        var plain = fixture.Subscribe("a-plain");
        var subscription = fixture.Subscribe("sub", ("a", FakeRuleEvaluator.MatchAll(
            new PropertyChange("TimeToLive", IsSystem: true, IsRemoval: false, PropertyValue.FromTimeSpan(Minute)))));
        var time = Now(fixture) + Minute;
        Schedule(fixture, time);

        fixture.Broker.Clock.Advance(Minute);

        await Assert.That(TopicFixture.Peek(plain).Single().ExpiresAt).IsNull();
        await Assert.That(TopicFixture.Peek(subscription).Single().ExpiresAt).IsEqualTo(time + Minute);
        await Assert.That(TopicFixture.Peek(subscription.DeadLetterQueue!)).IsEmpty();
        await AssertEverythingIsReleasedAsync(fixture);
    }

    [Test]
    public async Task Scheduled_message_that_becomes_a_duplicate_during_the_send_takes_no_space()
    {
        var fixture = new TopicFixture(change: topic => topic with { RequiresDuplicateDetection = true });
        var isFirst = true;
        var other = new SendOptions { MessageId = "b" };
        var subscription = fixture.Subscribe("sub", ("a", new FakeRuleEvaluator(_ =>
        {
            if (isFirst)
            {
                isFirst = false;
                BrokerFixture.Require(fixture.Topic.Enqueue(TestMessages.CreateText("other"), other).Error);
            }

            return new RuleEvaluation(RuleOutcome.Match, null, null);
        })));
        var numbers = new long[2];

        BrokerFixture.Require(fixture.Topic.EnqueueBatch(
            [
                new(TestMessages.CreateText("direct"), new SendOptions { MessageId = "a" }),
                new(TestMessages.CreateText("scheduled"), other with { ScheduledEnqueueTime = Now(fixture) + Minute }),
            ],
            numbers));

        await Assert.That(fixture.Topic.GetRuntimeInfo()!.Value.ScheduledMessageCount).IsEqualTo(0);
        await Assert.That(fixture.Topic.CancelScheduled([numbers[1]]).Code).IsEqualTo(BrokerErrorCode.MessageNotFound);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(TopicFixture.Peek(subscription).Sum(copy => (long)copy.Message.Bytes.Length));
        await AssertEverythingIsReleasedAsync(fixture);
    }

    private static DateTimeOffset Now(TopicFixture fixture) => fixture.Broker.Clock.GetUtcNow();

    private static long Schedule(TopicFixture fixture, DateTimeOffset time, EncodedMessage? message = null, string? sessionId = null,
        TimeSpan? timeToLive = null)
    {
        var result = fixture.Topic.Enqueue(
            message ?? TestMessages.CreateText(), new SendOptions { SessionId = sessionId, ScheduledEnqueueTime = time, TimeToLive = timeToLive });
        BrokerFixture.Require(result.Error);

        return result.SequenceNumber;
    }

    private static IEnumerable<long> GetTopicNumbers(MessageEntity subscription) =>
        TopicFixture.Peek(subscription).Select(copy => copy.EnqueuedSequenceNumber);

    /// <summary>Deletes the topic, and checks that nothing is counted twice or too little.</summary>
    private static async Task AssertEverythingIsReleasedAsync(TopicFixture fixture)
    {
        BrokerFixture.Require(fixture.Namespace.DeleteTopic("topic"));
        await Assert.That((fixture.Topic.Size.Bytes, fixture.Broker.Memory.UsedInBytes)).IsEqualTo((0L, 0L));
    }

    private sealed class DefectiveSink : IDeliverySink
    {
        public bool TryDeliver(in OutgoingDelivery delivery) => throw new InvalidOperationException("bug");

        public void OnDrained()
        {
        }

        public void OnClosed(BrokerError reason)
        {
        }
    }
}
