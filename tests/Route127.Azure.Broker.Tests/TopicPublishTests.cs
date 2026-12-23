using Route127.Testing;
using Route127.Tests.Shared;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <summary>
/// The tables "Entities and paths", "Publishing" and "Copies" of https://github.com/thomhurst/Route127/issues/21, as far as they
/// are about what is stored. <see cref="SubscriptionCopiesTests"/> has the decision about the copies.
/// </summary>
public class TopicPublishTests
{
    [Test]
    public async Task Hundred_subscriptions_hold_the_same_message()
    {
        var fixture = new TopicFixture();
        var subscriptions = Enumerable.Range(0, 100).Select(i => fixture.Subscribe($"s{i}")).ToArray();
        var message = TestMessages.CreateText();

        fixture.Send(message);

        await Assert.That(subscriptions.Select(entity => TopicFixture.Peek(entity).Single().Message))
            .All(held => ReferenceEquals(held, message));
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(message.Bytes.Length);
    }

    [Test]
    public async Task Send_succeeds_when_no_subscription_wants_the_message()
    {
        var fixture = new TopicFixture();

        await Assert.That(fixture.Send()).IsEqualTo(1);

        var unmatched = fixture.Subscribe("unmatched", ("r", FakeRuleEvaluator.MatchNone()));
        var withoutRules = fixture.Subscribe("without-rules");
        BrokerFixture.Require(fixture.Namespace.DeleteRule("topic", "without-rules", "$Default"));

        await Assert.That(fixture.Send()).IsEqualTo(2);
        await Assert.That(TopicFixture.Peek(unmatched)).IsEmpty();
        await Assert.That(TopicFixture.Peek(withoutRules)).IsEmpty();
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);
    }

    [Test]
    public async Task Later_subscriptions_and_rules_get_only_later_messages()
    {
        var fixture = new TopicFixture();
        var early = fixture.Subscribe("early", ("none", FakeRuleEvaluator.MatchNone()));
        fixture.Send();
        var late = fixture.Subscribe("late");
        BrokerFixture.Require(fixture.Namespace.CreateRule("topic", "early", fixture.CreateRule("all", FakeRuleEvaluator.MatchAll())));
        fixture.Send();
        BrokerFixture.Require(fixture.Namespace.UpdateRule("topic", "early", fixture.CreateRule("all", FakeRuleEvaluator.MatchNone())));
        fixture.Send();

        await Assert.That(TopicFixture.Peek(early).Select(delivery => delivery.EnqueuedSequenceNumber)).IsEquivalentTo([2L]);
        await Assert.That(TopicFixture.Peek(late).Select(delivery => delivery.EnqueuedSequenceNumber))
            .IsEquivalentTo([2L, 3L], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Numbers_and_times_are_those_of_the_topic_and_of_the_subscription()
    {
        var fixture = new TopicFixture();
        fixture.Send();
        var first = fixture.Subscribe("first");
        fixture.Send();
        var second = fixture.Subscribe("second");
        fixture.Broker.Clock.Advance(TimeSpan.FromSeconds(1));

        var number = fixture.Send();

        var inFirst = TopicFixture.Peek(first)[^1];
        var inSecond = TopicFixture.Peek(second)[^1];
        await Assert.That(number).IsEqualTo(3);
        await Assert.That((inFirst.SequenceNumber, inFirst.EnqueuedSequenceNumber)).IsEqualTo((2, 3));
        await Assert.That((inSecond.SequenceNumber, inSecond.EnqueuedSequenceNumber)).IsEqualTo((1, 3));
        await Assert.That(inFirst.EnqueuedTime).IsEqualTo(fixture.Broker.Clock.GetUtcNow());
        await Assert.That(inSecond.EnqueuedTime).IsEqualTo(inFirst.EnqueuedTime);
    }

    [Test]
    public async Task Batch_arrives_in_order_with_ascending_numbers()
    {
        var fixture = new TopicFixture();
        var plain = fixture.Subscribe("plain");
        var changing = fixture.Subscribe("changing", ("z", FakeRuleEvaluator.MatchAll()), ("a", TopicFixture.Set("Color", "blue")));
        fixture.Send();
        EnqueueItem[] items = [.. Enumerable.Range(0, 3).Select(i => new EnqueueItem(TestMessages.CreateText($"{i}"), default))];
        var numbers = new long[3];

        BrokerFixture.Require(fixture.Topic.EnqueueBatch(items, numbers));

        await Assert.That(numbers).IsEquivalentTo([2L, 3L, 4L], CollectionOrdering.Matching);
        await Assert.That(TopicFixture.Peek(plain).Skip(1).Select(delivery => delivery.Message))
            .IsEquivalentTo(items.Select(item => item.Message), CollectionOrdering.Matching);
        await Assert.That(TopicFixture.Peek(changing).Select(delivery => $"{delivery.EnqueuedSequenceNumber}{fixture.Get(delivery, "RuleName")}"))
            .IsEquivalentTo(["1", "1a", "2", "2a", "3", "3a", "4", "4a"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Five_matching_rules_of_which_two_have_actions_give_three_messages()
    {
        var fixture = new TopicFixture();
        var changing = fixture.Subscribe(
            "changing", ("a", TopicFixture.Set("Color", "blue")), ("b", FakeRuleEvaluator.MatchAll()), ("c", FakeRuleEvaluator.MatchAll()),
            ("d", FakeRuleEvaluator.MatchAll()), ("e", TopicFixture.Set("Size", "large")));
        var other = fixture.Subscribe("other");
        var message = TestMessages.CreateText();

        fixture.Send(message);

        var copies = TopicFixture.Peek(changing);
        await Assert.That(copies.Select(copy => $"{fixture.Get(copy, "RuleName")},{fixture.Get(copy, "Color")},{fixture.Get(copy, "Size")}"))
            .IsEquivalentTo([",,", "a,blue,", "e,,large"], CollectionOrdering.Matching);
        await Assert.That(copies.Numbers()).IsEquivalentTo([1L, 2L, 3L], CollectionOrdering.Matching);
        await Assert.That(TopicFixture.Peek(other).Single().Message).IsSameReferenceAs(message);
        await Assert.That(fixture.Get(TopicFixture.Peek(other).Single(), "Color")).IsNull();

        // The fake rewriter keeps the size, so there are three payloads of the same size.
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(3 * message.Bytes.Length);
    }

    [Test]
    public async Task Session_id_is_only_data_for_a_subscription_without_sessions()
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe("sub");

        fixture.Send(sessionId: "session");

        var (sink, _) = BrokerFixture.Receive(subscription, credit: 1);
        await Assert.That(sink.Deliveries.Count).IsEqualTo(1);
    }

    // Unconfirmed: that such a copy is dead-lettered.
    [Test]
    public async Task Copy_without_a_session_id_is_dead_lettered_where_sessions_are_required()
    {
        var fixture = new TopicFixture();
        MessageEntity[] requiring = [CreateWithSessions(fixture, "a"), CreateWithSessions(fixture, "b")];
        var plain = fixture.Subscribe("plain");
        var message = TestMessages.CreateText();

        var number = fixture.Send(message);
        fixture.Send(message, sessionId: "session");

        await Assert.That(TopicFixture.Peek(plain).Length).IsEqualTo(2);
        foreach (var subscription in requiring)
        {
            await Assert.That(TopicFixture.Peek(subscription).Single().EnqueuedSequenceNumber).IsEqualTo(number + 1);
            var dead = TopicFixture.Peek(subscription.DeadLetterQueue!).Single();
            await Assert.That(dead.EnqueuedSequenceNumber).IsEqualTo(number);
            await Assert.That(fixture.Get(dead, "DeadLetterReason")).IsEqualTo("Session ID is null");
            await Assert.That(fixture.Get(dead, "DeadLetterErrorDescription"))
                .IsEqualTo("Session enabled entity doesn't allow a message whose session identifier is null.");
        }

        // They get the same reason, so they share one payload too.
        await Assert.That(TopicFixture.Peek(requiring[0].DeadLetterQueue!).Single().Message)
            .IsSameReferenceAs(TopicFixture.Peek(requiring[1].DeadLetterQueue!).Single().Message);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(3 * message.Bytes.Length);
    }

    [Test]
    public async Task Action_that_changes_the_session_id_puts_its_copy_into_that_session()
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe(
            new SubscriptionDescription("topic", "sub") { RequiresSession = true }, ("a", TopicFixture.Set("SessionId", "new", isSystem: true)));

        fixture.Send(sessionId: "old");

        await Assert.That(CountInSession(subscription, "old")).IsEqualTo(0);
        await Assert.That(CountInSession(subscription, "new")).IsEqualTo(1);
    }

    [Test]
    public async Task Action_that_changes_the_scheduled_time_or_message_id_has_no_effect_on_delivery()
    {
        var fixture = new TopicFixture();
        var later = PropertyValue.FromDateTime(fixture.Broker.Clock.GetUtcNow().AddHours(1));
        var subscription = fixture.Subscribe("sub", ("a", FakeRuleEvaluator.MatchAll(
            new PropertyChange("ScheduledEnqueueTimeUtc", IsSystem: true, IsRemoval: false, later),
            new PropertyChange("MessageId", IsSystem: true, IsRemoval: false, PropertyValue.FromString("other")))));

        fixture.Send();

        var (sink, _) = BrokerFixture.Receive(subscription, credit: 1);
        await Assert.That(sink.Deliveries.Count).IsEqualTo(1);
    }

    [Test]
    [Arguments(null, true)]
    [Arguments(true, true)]
    [Arguments(false, false)]
    public async Task Rule_that_fails_dead_letters_one_copy_if_the_subscription_asks_for_it(bool? setting, bool isDeadLettered)
    {
        var fixture = new TopicFixture();
        var failing = fixture.Subscribe(
            new SubscriptionDescription("topic", "failing") { DeadLetteringOnFilterEvaluationExceptions = setting },
            ("a", FakeRuleEvaluator.Failing("first")), ("b", FakeRuleEvaluator.Failing("second", actionFailed: true)),
            ("c", FakeRuleEvaluator.MatchAll()));
        var other = fixture.Subscribe("other");

        var number = fixture.Send();

        await Assert.That(TopicFixture.Peek(failing).Length).IsEqualTo(1);
        await Assert.That(TopicFixture.Peek(other).Length).IsEqualTo(1);
        string[] expected = isDeadLettered ? [$"{number} FilterException: Rule 'a': first"] : [];
        await Assert.That(TopicFixture.Peek(failing.DeadLetterQueue!).Select(dead =>
                $"{dead.EnqueuedSequenceNumber} {fixture.Get(dead, "DeadLetterReason")}: {fixture.Get(dead, "DeadLetterErrorDescription")}"))
            .IsEquivalentTo(expected);
    }

    [Test]
    [Arguments("Active", 1)]
    [Arguments("ReceiveDisabled", 1)]
    [Arguments("Disabled", 1)]
    [Arguments("SendDisabled", 0)]
    public async Task Status_of_a_subscription_decides_whether_it_collects(string status, int expected)
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe("sub");
        SetStatus(fixture, status);

        fixture.Send();

        SetStatus(fixture, "Active");
        await Assert.That(TopicFixture.Peek(subscription).Length).IsEqualTo(expected);

        static void SetStatus(TopicFixture fixture, string status) => BrokerFixture.Require(
            fixture.Namespace.UpdateSubscription(new SubscriptionDescription("topic", "sub") { Status = status }).Error);
    }

    [Test]
    [Arguments("Active", BrokerErrorCode.None)]
    [Arguments("ReceiveDisabled", BrokerErrorCode.None)]
    [Arguments("SendDisabled", BrokerErrorCode.EntityDisabled)]
    [Arguments("Disabled", BrokerErrorCode.EntityDisabled)]
    public async Task Status_of_a_topic_decides_whether_it_accepts_messages(string status, BrokerErrorCode expected)
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe("sub");
        BrokerFixture.Require(fixture.Namespace.UpdateTopic(new TopicDescription("topic") { Status = status }));

        await Assert.That(BrokerFixture.Send(fixture.Topic).Code).IsEqualTo(expected);
        await Assert.That(fixture.Topic.EnqueueBatch([], []).Code).IsEqualTo(expected);
        await Assert.That(TopicFixture.Peek(subscription).Length).IsEqualTo(expected == BrokerErrorCode.None ? 1 : 0);
    }

    [Test]
    public async Task Each_kind_of_entity_has_only_its_own_operations()
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe("sub");
        var destination = new OutgoingDelivery[1];

        BrokerErrorCode[] onTopic =
        [
            fixture.Topic.AddConsumer(new RecordingDeliverySink(), default).Error.Code,
            fixture.Topic.Settle(Guid.NewGuid(), default).Code,
            fixture.Topic.RenewLock(Guid.NewGuid()).Error.Code,
            fixture.Topic.Peek(0, null, destination).Error.Code,
            fixture.Topic.ReceiveBySequenceNumber([1], ReceiveMode.PeekLock, null, destination).Error.Code,
            fixture.Topic.DeleteMessages(1, DateTimeOffset.MaxValue, null).Error.Code,
        ];
        BrokerErrorCode[] onSubscription =
        [
            BrokerFixture.Send(subscription).Code,
            subscription.EnqueueBatch([new EnqueueItem(TestMessages.CreateText(), default)], new long[1]).Code,
            subscription.CancelScheduled([1]).Code,
        ];

        await Assert.That(onTopic).All(code => code == BrokerErrorCode.NotAllowed);
        await Assert.That(onSubscription).All(code => code == BrokerErrorCode.NotAllowed);
    }

    [Test]
    public async Task Send_that_does_not_fit_stores_nothing_anywhere()
    {
        var fixture = new TopicFixture();
        MessageEntity[] subscriptions = [fixture.Subscribe("a"), fixture.Subscribe("b"), CreateWithSessions(fixture, "c")];

        // The limit is 1,024 MB. The payload and the dead-lettered copy for "c" count 512 MB each.
        var large = TopicFixture.CreateLarge(513);
        EnqueueItem[] batch = [new EnqueueItem(TestMessages.CreateText(), default), new EnqueueItem(large, default)];
        await Assert.That(fixture.Topic.EnqueueBatch(batch, new long[2]).Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(fixture.Topic.Enqueue(large, default).Error.Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await AssertEmpty(fixture, subscriptions);

        // A refused send leaves no gap in the numbers.
        await Assert.That(fixture.Send(TopicFixture.CreateLarge(512))).IsEqualTo(1);
        await Assert.That(BrokerFixture.Send(fixture.Topic).Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
    }

    // An unchanged message is reserved after all rules, so a refused send evaluates the rules of every subscription.
    [Test]
    [Arguments(false, BrokerErrorCode.QuotaExceeded)]
    [Arguments(true, BrokerErrorCode.ServerBusy)]
    public async Task Unchanged_message_that_does_not_fit_is_refused_after_all_rules_and_leaves_nothing_behind(
        bool isBudgetUsed, BrokerErrorCode expected)
    {
        var fixture = new TopicFixture(memoryBudgetInBytes: isBudgetUsed ? 10_000 : long.MaxValue);
        var evaluations = 0;
        var subscriptions = new[] { "first", "second" }
            .Select(name => fixture.Subscribe(name, ("r", FakeRuleEvaluator.MatchWhen(_ => ++evaluations > 0)))).ToArray();
        var message = isBudgetUsed ? new EncodedMessage(new byte[10_000], default) : TopicFixture.CreateLarge(1025);

        await Assert.That(fixture.Topic.Enqueue(message, default).Error.Code).IsEqualTo(expected);

        await Assert.That(evaluations).IsEqualTo(2);
        await AssertNothingStored(subscriptions);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    [Arguments(1, 5, 1)]
    [Arguments(5, 1, 1)]
    [Arguments(1, 1, 5)]
    public async Task Send_makes_no_more_changed_copies_than_fit(int subscriptions, int rules, int messages)
    {
        var rewriter = new CallbackRewriter();
        var fixture = new TopicFixture(rewriter);
        var entities = Enumerable.Range(0, subscriptions)
            .Select(s => fixture.Subscribe(
                $"s{s}", [.. Enumerable.Range(0, rules).Select(r => ($"r{r}", (IRuleEvaluator)TopicFixture.Set("Color", "blue")))]))
            .ToArray();
        var batch = Enumerable.Repeat(new EnqueueItem(TopicFixture.CreateLarge(400), default), messages).ToArray();

        // The limit is 1,024 MB, so the third copy is the first that does not fit.
        await Assert.That(fixture.Topic.EnqueueBatch(batch, new long[messages]).Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(rewriter.Calls).IsEqualTo(3);
        await AssertEmpty(fixture, entities);
    }

    [Test]
    public async Task Exception_during_a_send_returns_the_space_of_the_copies_made_before()
    {
        var fixture = new TopicFixture(new CallbackRewriter());
        var subscription = fixture.Subscribe(
            "sub", ("a", TopicFixture.Set("Color", "blue")), ("b", new FakeRuleEvaluator(_ => throw new InvalidOperationException("bug"))));

        await Assert.That(() => fixture.Send()).Throws<InvalidOperationException>();
        await AssertEmpty(fixture, subscription);
    }

    [Test]
    public async Task Changed_copy_that_is_dead_lettered_counts_once()
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe(
            new SubscriptionDescription("topic", "sub") { RequiresSession = true }, ("a", TopicFixture.Set("Color", "blue")));

        fixture.Send();

        await Assert.That(fixture.Topic.Size.Bytes)
            .IsEqualTo(TopicFixture.Peek(subscription.DeadLetterQueue!).Single().Message.Bytes.Length);
        BrokerFixture.Receive(subscription.DeadLetterQueue!, credit: 1);
        await AssertEmpty(fixture, subscription);
    }

    [Test]
    public async Task Space_is_free_again_when_the_last_subscription_lets_go_of_a_message()
    {
        var fixture = new TopicFixture();
        MessageEntity[] subscriptions = [fixture.Subscribe("a"), fixture.Subscribe("b"), fixture.Subscribe("c")];
        var size = TestMessages.CreateText().Bytes.Length;
        fixture.Send();

        BrokerFixture.Receive(subscriptions[0], credit: 1);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(size);

        // Dead-lettered with a reason, it is a payload of its own.
        var (sink, _) = BrokerFixture.Receive(subscriptions[1], credit: 1, ReceiveMode.PeekLock);
        BrokerFixture.Require(subscriptions[1].Settle(
            sink.Deliveries.Single().LockToken, new Settlement(SettlementKind.DeadLetter) { DeadLetterReason = "reason" }));
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(2 * size);
        await Assert.That(fixture.Namespace.GetRuntimeInfo("topic")!.Value.SizeInBytes).IsEqualTo(2 * size);

        // Dead-lettered without one, it is still the same payload.
        (sink, _) = BrokerFixture.Receive(subscriptions[2], credit: 1, ReceiveMode.PeekLock);
        BrokerFixture.Require(subscriptions[2].Settle(sink.Deliveries.Single().LockToken, new Settlement(SettlementKind.DeadLetter)));
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(2 * size);

        BrokerFixture.Receive(subscriptions[2].DeadLetterQueue!, credit: 1);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(size);
        BrokerFixture.Require(fixture.Namespace.DeleteSubscription("topic", "b"));
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);
    }

    [Test]
    public async Task Abandon_with_changes_replaces_the_payload_in_one_subscription_only()
    {
        var fixture = new TopicFixture();
        var changing = fixture.Subscribe("changing");
        var other = fixture.Subscribe("other");
        var message = TestMessages.CreateText();
        fixture.Send(message);
        var (sink, consumer) = BrokerFixture.Receive(changing, credit: 1, ReceiveMode.PeekLock);

        BrokerFixture.Require(changing.Settle(sink.Deliveries.Single().LockToken, new Settlement(SettlementKind.Abandon)
        {
            PropertiesToModify = [new PropertyChange("Color", IsSystem: false, IsRemoval: false, PropertyValue.FromString("blue"))],
        }));
        consumer.Close();

        await Assert.That(fixture.Get(TopicFixture.Peek(changing).Single(), "Color")).IsEqualTo("blue");
        await Assert.That(TopicFixture.Peek(changing).Single().DeliveryCount).IsEqualTo(1);
        await Assert.That(TopicFixture.Peek(other).Single().Message).IsSameReferenceAs(message);
        await Assert.That(TopicFixture.Peek(other).Single().DeliveryCount).IsEqualTo(0);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(2 * message.Bytes.Length);
        BrokerFixture.Receive(changing, credit: 1);
        BrokerFixture.Receive(other, credit: 1);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);
    }

    [Test]
    public async Task Subscription_that_is_deleted_during_a_publish_is_skipped()
    {
        var fixture = new TopicFixture();
        var deleted = fixture.Subscribe("a");
        var disabled = fixture.Subscribe("b");
        var kept = fixture.Subscribe("c", ("r", FakeRuleEvaluator.MatchWhen(_ =>
        {
            BrokerFixture.Require(fixture.Namespace.DeleteSubscription("topic", "a"));
            BrokerFixture.Require(fixture.Namespace.UpdateSubscription(
                new SubscriptionDescription("topic", "b") { Status = "SendDisabled" }).Error);
            return true;
        })));

        fixture.Send();

        await Assert.That(deleted.SizeInBytes + disabled.SizeInBytes).IsEqualTo(0);
        await Assert.That(TopicFixture.Peek(kept).Length).IsEqualTo(1);
        BrokerFixture.Receive(kept, credit: 1);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);
    }

    [Test]
    public async Task Subscription_that_is_deleted_before_its_dead_letter_copy_is_stored_lets_go_of_it()
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe(
            "sub", ("a", FakeRuleEvaluator.MatchAll()), ("b", FakeRuleEvaluator.Failing("error")));
        var (sink, _) = BrokerFixture.Receive(subscription, credit: 1, ReceiveMode.PeekLock);

        // The lock of the delivered copy starts the timer, after the first copy is stored and before the dead-lettered one is.
        fixture.Broker.Timers.OnCreate = () => BrokerFixture.Require(fixture.Namespace.DeleteSubscription("topic", "sub"));
        fixture.Send();

        await Assert.That(sink.Deliveries.Count).IsEqualTo(1);
        await Assert.That(subscription.DeadLetterQueue!.SizeInBytes).IsEqualTo(0);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);
    }

    [Test]
    [Arguments(true, BrokerErrorCode.EntityNotFound)]
    [Arguments(false, BrokerErrorCode.EntityDisabled)]
    public async Task Topic_that_goes_away_during_a_publish_refuses_the_message(bool isDeleted, BrokerErrorCode expected)
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe("sub", ("r", FakeRuleEvaluator.MatchWhen(_ =>
        {
            BrokerFixture.Require(isDeleted
                ? fixture.Namespace.DeleteTopic("topic")
                : fixture.Namespace.UpdateTopic(new TopicDescription("topic") { Status = "SendDisabled" }).Error);
            return true;
        })));

        await Assert.That(BrokerFixture.Send(fixture.Topic).Code).IsEqualTo(expected);

        await Assert.That(subscription.SizeInBytes).IsEqualTo(0);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);
    }

    [Test]
    [Timeout(30_000)]
    public async Task Rule_that_blocks_holds_no_lock(CancellationToken ct)
    {
        using var evaluating = new SemaphoreSlim(0);
        using var release = new ManualResetEventSlim();
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe("sub");
        fixture.Send();
        BrokerFixture.Require(fixture.Namespace.CreateRule("topic", "sub", fixture.CreateRule("slow", FakeRuleEvaluator.MatchWhen(_ =>
        {
            evaluating.Release();
            release.Wait(ct);
            return true;
        }))));

        var sending = Task.Run(() => fixture.Send(), ct);
        await evaluating.WaitAsync(ct);

        // On this thread, so that a held lock would hang here.
        var (sink, _) = BrokerFixture.Receive(subscription, credit: 2, ReceiveMode.PeekLock);
        BrokerFixture.Require(subscription.Settle(sink.Deliveries.Single().LockToken, new Settlement(SettlementKind.Complete)));
        var info = fixture.Namespace.GetRuntimeInfo("topic");
        fixture.Subscribe("new");
        await Assert.That(info!.Value.SubscriptionCount).IsEqualTo(1);
        await Assert.That(sending.IsCompleted).IsFalse();

        release.Set();
        await sending;
        await Assert.That(sink.Deliveries.Count).IsEqualTo(2);
    }

    [Test]
    [Timeout(30_000)]
    public async Task Messages_are_rewritten_without_a_lock(CancellationToken ct)
    {
        using var rewriting = new SemaphoreSlim(0);
        using var release = new SemaphoreSlim(0);
        var rewriter = new CallbackRewriter
        {
            OnApply = () =>
            {
                rewriting.Release();
                release.Wait(ct);
            },
        };
        var fixture = new TopicFixture(rewriter);
        MessageEntity[] subscriptions =
        [
            fixture.Subscribe("changed", ("a", TopicFixture.Set("Color", "blue"))),
            fixture.Subscribe("failing", ("a", FakeRuleEvaluator.Failing("error"))),
            CreateWithSessions(fixture, "sessions"),
        ];

        var message = TestMessages.CreateText();
        var sending = Task.Run(() => fixture.Send(message), ct);
        for (var i = 0; i < subscriptions.Length; i++)
        {
            await rewriting.WaitAsync(ct);

            // Nothing is stored before the last rewrite, and each of these takes the lock of an entity. The space of the copies
            // that are ready is reserved.
            await AssertNothingStored(subscriptions);
            await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(i * message.Bytes.Length);
            release.Release();
        }

        await sending;
        await Assert.That(rewriter.Calls).IsEqualTo(3);
        await Assert.That(TopicFixture.Peek(subscriptions[0]).Length).IsEqualTo(1);
        await Assert.That(TopicFixture.Peek(subscriptions[1].DeadLetterQueue!).Length).IsEqualTo(1);
        await Assert.That(TopicFixture.Peek(subscriptions[2].DeadLetterQueue!).Length).IsEqualTo(1);
    }

    // A rule change swaps two rules that together match every message once. A mixture would match twice or not at all.
    [Test]
    [Timeout(60_000)]
    public async Task Each_message_follows_one_state_of_the_rules_and_keeps_the_order_of_its_sender(CancellationToken ct)
    {
        const int Senders = 3;
        const int Messages = 5_000;
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe("sub", ("r", FakeRuleEvaluator.MatchAll()));
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var old = fixture.CreateRule("r", FakeRuleEvaluator.MatchAll());
        var changed = fixture.CreateRule("r", TopicFixture.Set("Color", "blue"));
        var changing = Task.Run(
            () =>
            {
                for (var i = 0; !stop.IsCancellationRequested; i++)
                {
                    BrokerFixture.Require(fixture.Namespace.UpdateRule("topic", "sub", i % 2 == 0 ? changed : old));
                }
            },
            ct);

        var sent = await Task.WhenAll(Enumerable.Range(0, Senders).Select(_ => Task.Run(
            () => Enumerable.Range(0, Messages).Select(_ => fixture.Send()).ToArray(), ct)));
        await stop.CancelAsync();
        await changing;

        var (sink, _) = BrokerFixture.Receive(subscription, credit: int.MaxValue);
        var received = sink.Deliveries.Select(delivery => delivery.EnqueuedSequenceNumber).ToArray();
        await Assert.That(received.Length).IsEqualTo(Senders * Messages);
        await Assert.That(received.Distinct().Count()).IsEqualTo(received.Length);
        foreach (var numbers in sent)
        {
            var own = numbers.ToHashSet();
            await Assert.That(received.Where(own.Contains).SequenceEqual(numbers)).IsTrue();
        }

        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);
    }

    [Test]
    [Timeout(60_000)]
    public async Task Size_returns_to_zero_after_subscriptions_come_and_go_during_sends(CancellationToken ct)
    {
        var fixture = new TopicFixture();
        fixture.Subscribe("kept");
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var sending = Enumerable.Range(0, 3).Select(_ => Task.Run(
            () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    fixture.Send();
                }
            },
            ct)).ToArray();

        for (var i = 0; i < 500; i++)
        {
            CreateWithSessions(fixture, "sessions");
            fixture.Broker.CreateSubscription(name: "sub");
            BrokerFixture.Require(fixture.Namespace.DeleteSubscription("topic", "sub"));
            BrokerFixture.Require(fixture.Namespace.DeleteSubscription("topic", "sessions"));
        }

        await stop.CancelAsync();
        await Task.WhenAll(sending);
        BrokerFixture.Require(fixture.Namespace.DeleteSubscription("topic", "kept"));
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);
    }

    [Test]
    public async Task Publishing_allocates_nothing_for_each_subscription()
    {
        var few = MeasureSend(subscriptions: 1);
        var many = MeasureSend(subscriptions: 100);

        await Assert.That(many).IsEqualTo(few);

        static long MeasureSend(int subscriptions)
        {
            var fixture = new TopicFixture();
            for (var i = 0; i < subscriptions; i++)
            {
                BrokerFixture.Require(fixture.Subscribe($"s{i}").AddConsumer(
                    new DiscardingSink(), new ConsumerOptions(ReceiveMode.ReceiveAndDelete))).UpdateCredit(uint.MaxValue, drain: false);
            }

            var message = TestMessages.CreateText();
            for (var i = 0; i < 2 * MessageSegment.SlotCount; i++)
            {
                fixture.Send(message);
            }

            return Allocations.Measure(() => fixture.Send(message));
        }
    }

    [Test]
    public async Task Rules_of_all_subscriptions_use_one_reader_and_default_rules_need_none()
    {
        var readers = new CountingReaders();
        var broker = new Broker(
            new BrokerClocks(TimeProvider.System, TimeProvider.System), BrokerFixture.CreateRewriter(), readers, BrokerFixture.CreateRuleCompiler());
        BrokerFixture.Require(broker.Namespace.CreateTopic(new TopicDescription("topic")));
        BrokerFixture.Require(broker.Namespace.CreateSubscription(new SubscriptionDescription("topic", "a"), null));
        broker.TryGetEntity("topic", out var topic);

        BrokerFixture.Require(BrokerFixture.Send(topic!));
        await Assert.That(readers.Created).IsEqualTo(0);

        var filter = new RuleDescription("r", new SqlFilter("fake"));
        BrokerFixture.Require(broker.Namespace.CreateSubscription(new SubscriptionDescription("topic", "b"), filter));
        BrokerFixture.Require(broker.Namespace.CreateSubscription(new SubscriptionDescription("topic", "c"), filter));
        BrokerFixture.Require(BrokerFixture.Send(topic!));
        await Assert.That(readers.Created).IsEqualTo(1);
    }

    private static MessageEntity CreateWithSessions(TopicFixture fixture, string name) =>
        fixture.Subscribe(new SubscriptionDescription("topic", name) { RequiresSession = true });

    private static int CountInSession(MessageEntity entity, string sessionId) =>
        BrokerFixture.Require(entity.Peek(0, sessionId, new OutgoingDelivery[10]));

    private static async Task AssertEmpty(TopicFixture fixture, params MessageEntity[] subscriptions)
    {
        await AssertNothingStored(subscriptions);
        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(0);
    }

    private static async Task AssertNothingStored(MessageEntity[] subscriptions)
    {
        foreach (var subscription in subscriptions)
        {
            await Assert.That(subscription.SizeInBytes + subscription.DeadLetterQueue!.SizeInBytes).IsEqualTo(0);
        }
    }

    private sealed class DiscardingSink : IDeliverySink
    {
        public bool TryDeliver(in OutgoingDelivery delivery) => true;

        public void OnDrained()
        {
        }

        public void OnClosed(BrokerError reason)
        {
        }
    }

    private sealed class CountingReaders : IMessagePropertyReaderFactory
    {
        public int Created { get; private set; }

        public IMessagePropertyReader Create(EncodedMessage message)
        {
            Created++;

            return new FakeMessagePropertyReader();
        }
    }
}
