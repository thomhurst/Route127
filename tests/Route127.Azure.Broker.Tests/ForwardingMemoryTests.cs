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
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsBetween(Limit, (Limit * 110 / 100) + MessageCharge);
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

    // Both subscriptions forward what they share, so neither gives it back before the other one has room for its own copy. The margin
    // only lets sources go on sooner, so forwarding has to end without it too.
    [Test]
    [Arguments(100)]
    [Arguments(105)]
    [Arguments(MemoryBudget.ForwardingPercentage)]
    public async Task Source_whose_messages_are_forwarded_twice_is_emptied_with_any_margin(int percentage)
    {
        var fixture = new ForwardingFixture(memoryBudgetInBytes: 200_000, forwardingPercentage: percentage);
        var targets = SubscribeTwoTargets(fixture);
        var sent = FillSources(fixture, count: 1, size: 1_000);

        await AssertEmptiesAsync(fixture, targets, 2 * sent);
    }

    // The sources take a little of the margin with each message, and together all of it. A subscription then needs room for a whole
    // copy, because the other one still holds what they share.
    [Test]
    [Arguments(1)]
    [Arguments(20)]
    [Arguments(100)]
    public async Task Many_sources_do_not_take_the_room_that_later_hops_need(int sources)
    {
        var fixture = new ForwardingFixture(memoryBudgetInBytes: Limit);
        var targets = SubscribeTwoTargets(fixture);
        var sent = FillSources(fixture, sources, size: 100);

        await AssertEmptiesAsync(fixture, targets, 2 * sent);
    }

    // Four hops, and each topic gives every message to two subscriptions that forward it. All messages of one hop can wait for the next
    // one, so each hop needs room that the earlier ones cannot take.
    [Test]
    [Arguments(100)]
    [Arguments(5_000)]
    public async Task Messages_of_many_sources_make_every_hop(int size)
    {
        var fixture = new ForwardingFixture(memoryBudgetInBytes: Limit);
        var target = fixture.CreateQueue("target");
        fixture.Subscribe("topic-3", "first", "target");
        fixture.Subscribe("topic-3", "second", "target");
        fixture.Subscribe("topic-2", "first", "topic-3");
        fixture.Subscribe("topic-2", "second", "topic-3");
        fixture.Subscribe("topic", "first", "topic-2");
        fixture.Subscribe("topic", "second", "topic-2");
        var sent = FillSources(fixture, count: 20, size);

        // The margin of the first hop, and one message for each later one.
        var most = (Limit * MemoryBudget.ForwardingPercentage / 100) + (3 * (size + 1_000));
        await AssertEmptiesAsync(fixture, [target], 8 * sent, most);
    }

    // The topic accepted the messages before, so nothing refuses the records of their copies, and usage goes far above the limit.
    [Test]
    public async Task Scheduled_messages_that_become_active_above_the_limit_are_forwarded()
    {
        var fixture = new ForwardingFixture(memoryBudgetInBytes: Limit);
        var targets = SubscribeTwoTargets(fixture);
        var sent = FillTopic(fixture, size: 100, new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddMinutes(5) });

        fixture.Broker.Clock.Advance(TimeSpan.FromMinutes(6));

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsGreaterThan(Limit * MemoryBudget.ForwardingPercentage / 100);
        await AssertEmptiesAsync(fixture, targets, 2 * sent);
    }

    // Each group of messages that becomes active leaves room for what it adds, and not for what forwards add meanwhile.
    [Test]
    public async Task Messages_that_become_active_one_by_one_do_not_let_forwards_use_more_and_more()
    {
        const int Size = 5_000;
        var fixture = new ForwardingFixture(memoryBudgetInBytes: Limit);
        var target = fixture.CreateQueue("target");
        for (var i = 0; i < 5; i++)
        {
            fixture.Subscribe("copies", $"sub-{i}", "target");
        }

        fixture.Subscribe("topic", "first", "copies");
        fixture.Subscribe("topic", "second", "copies");
        var topic = fixture.Broker.GetEntity("topic");
        var sent = 0;
        while (topic.Enqueue(
            new EncodedMessage(new byte[Size], default),
            new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddMinutes(sent + 1) }).Error.IsSuccess)
        {
            sent++;
        }

        // Nobody receives meanwhile, so what is forwarded stays.
        for (var i = 0; i < sent; i++)
        {
            fixture.Broker.Clock.Advance(TimeSpan.FromMinutes(1));
            fixture.Forward();
        }

        // The margin, the two records of each message, and one message for each hop.
        var most = (Limit * MemoryBudget.ForwardingPercentage / 100) + (sent * 2 * MemoryOverhead.Record) + (3 * (Size + 1_000));
        await AssertEmptiesAsync(fixture, [target], 10 * sent, most);
    }

    [Test]
    public async Task Messages_of_a_transaction_that_need_more_than_the_limit_are_forwarded()
    {
        const int Messages = BrokerTransaction.MaxMessages;
        var transactions = new TransactionFixture(memoryBudgetInBytes: Messages * 300);
        var fixture = transactions.Entities;
        var targets = SubscribeTwoTargets(fixture);
        var transaction = transactions.Begin();
        for (var i = 0; i < Messages; i++)
        {
            BrokerFixture.Require(
                fixture.Broker.GetEntity("topic").Enqueue(new EncodedMessage(new byte[100], default), default, transaction).Error);
        }

        transactions.End(transaction, commits: true);

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsGreaterThan(fixture.Broker.Memory.LimitInBytes * MemoryBudget.ForwardingPercentage / 100);
        await AssertEmptiesAsync(fixture, targets, 2 * Messages);
    }

    // The subscriptions share each message until it expires. Then each one has a dead letter of its own, which needs twice the memory.
    [Test]
    public async Task Dead_letters_that_no_longer_share_a_message_are_forwarded()
    {
        var fixture = new ForwardingFixture(memoryBudgetInBytes: Limit);
        var targets = SubscribeTwoTargets(fixture);
        fixture.Broker.CreateTopic("source");
        foreach (var name in (string[])["first", "second"])
        {
            BrokerFixture.Require(fixture.Namespace.CreateSubscription(
                new SubscriptionDescription("source", name)
                {
                    DeadLetteringOnMessageExpiration = true, ForwardDeadLetteredMessagesTo = "topic",
                },
                null));
        }

        var sent = FillTopic(fixture, size: 5_000, new SendOptions { TimeToLive = TimeSpan.FromMinutes(5) }, "source");

        fixture.Broker.Clock.Advance(TimeSpan.FromMinutes(6));

        // Messages leave a subscription when somebody looks for one.
        await Assert.That(Drain(fixture.Get("source/Subscriptions/first"))).IsEqualTo(0);
        await Assert.That(Drain(fixture.Get("source/Subscriptions/second"))).IsEqualTo(0);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsGreaterThan(Limit * 3 / 2);
        await AssertEmptiesAsync(fixture, targets, 4 * sent);
    }

    // The changed copies take more than the margin in one step, and the subscriptions then still need room for what they share.
    [Test]
    public async Task Large_copies_above_the_margin_leave_room_for_the_next_hop()
    {
        var fixture = CreateChanging(subscriptions: 2, budget: Limit);
        MessageEntity[] targets = [fixture.CreateQueue("target-0"), fixture.CreateQueue("target-1")];
        for (var i = 0; i < 2; i++)
        {
            var target = $"target-{i}";
            BrokerFixture.Require(fixture.Namespace.UpdateSubscription(
                fixture.Namespace.GetSubscription("topic", $"sub-{i}")! with { ForwardTo = target }));
        }

        var sent = FillSources(fixture, count: 2, size: 120_000);

        // One copy of the default rule and one of the other rule, for each subscription.
        await AssertEmptiesAsync(fixture, targets, 4 * sent);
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

    // Usage can stay above the limit, and a source that is still in the list would stay in memory for as long. Memory that returns
    // makes work only when a forwarder is in the list.
    [Test]
    [Arguments("delete")]
    [Arguments("clear")]
    [Arguments("delete via")]
    [Arguments("close")]
    public async Task Source_that_stops_forwarding_no_longer_waits_for_memory(string change)
    {
        var fixture = CreateWithoutMemory();
        if (change is "delete via" or "close")
        {
            BrokerFixture.Require(fixture.Get("via").AddTransfer("target", fixture.CreateMessage(messageId: "2"), default));
        }

        fixture.Forward();
        switch (change)
        {
            case "clear":
                fixture.Update("source", queue => queue with { ForwardTo = "" });
                break;
            case "delete via":
                BrokerFixture.Require(fixture.Namespace.DeleteQueue("via"));
                goto default;
            case "close":
                await Assert.That(fixture.Broker.ConnectionTimers.Created.Any(timer => timer.IsSet)).IsTrue();
                fixture.Broker.Broker.Close();
                await Assert.That(fixture.Broker.ConnectionTimers.Created.Any(timer => timer.IsSet)).IsFalse();
                break;
            default:
                BrokerFixture.Require(fixture.Namespace.DeleteQueue("source"));
                break;
        }

        fixture.Broker.Memory.Release(2 * Limit);

        await Assert.That(fixture.Broker.WaitingForwarders).IsEqualTo(0);
    }

    [Test]
    public async Task Source_that_is_deleted_during_an_attempt_does_not_wait_for_memory()
    {
        var fixture = CreateWithoutMemory();

        // The destination reads the clock before it reserves, and the forwarder after it was refused.
        fixture.Broker.Timers.OnNextRead = () => fixture.Broker.Timers.OnNextRead =
            () => BrokerFixture.Require(fixture.Namespace.DeleteQueue("source"));
        fixture.Forward();
        await Assert.That(fixture.Broker.Broker.TryGetEntity("source", out _)).IsFalse();
        fixture.Broker.Memory.Release(2 * Limit);

        await Assert.That(fixture.Broker.WaitingForwarders).IsEqualTo(0);
    }

    // The timer can end the wait before memory returns, and the forwarder then has nothing to do but is still in the list.
    [Test]
    public async Task Source_that_is_deleted_after_its_wait_no_longer_waits_for_memory()
    {
        var fixture = CreateWithoutMemory();
        fixture.Forward();
        BrokerFixture.Require(fixture.Namespace.DeleteQueue("target"));
        fixture.Broker.ConnectionClock.Advance(TimeSpan.FromSeconds(1));
        fixture.Forward();
        await Assert.That(ForwardingFixture.Peek(fixture.GetFailed("source")).Length).IsEqualTo(1);

        BrokerFixture.Require(fixture.Namespace.DeleteQueue("source"));
        fixture.Broker.Memory.Release(2 * Limit);

        await Assert.That(fixture.Broker.WaitingForwarders).IsEqualTo(0);
    }

    // Neither subscription gives the message back before the other one has forwarded it, and nobody can receive it from them.
    [Test]
    public async Task Large_message_that_forwarding_subscriptions_share_reaches_both_destinations()
    {
        var fixture = new ForwardingFixture(memoryBudgetInBytes: 200_000);
        var targets = new[] { fixture.CreateQueue("target-1"), fixture.CreateQueue("target-2") };
        fixture.Subscribe("topic", "first", "target-1");
        fixture.Subscribe("topic", "second", "target-2");
        BrokerFixture.Require(
            fixture.Broker.GetEntity("topic").Enqueue(new EncodedMessage(new byte[150_000], default), default).Error);

        fixture.Forward();

        foreach (var target in targets)
        {
            await Assert.That(Drain(target)).IsEqualTo(1);
        }

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    // The payload uses the credit up, and the record is reserved on its own. Nothing else frees memory.
    [Test]
    public async Task Large_messages_that_fill_the_budget_are_forwarded_to_a_topic()
    {
        var fixture = new ForwardingFixture(memoryBudgetInBytes: Limit);
        var subscription = fixture.Subscribe("topic", "sub");
        var source = fixture.CreateQueue("source", "topic");
        SendLarge(source, count: 4, size: 240_000);

        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(source)).IsEmpty();
        await Assert.That(Drain(subscription)).IsEqualTo(4);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    // Each changed copy is a payload of its own, and the source gives back only one. Three payloads fit in the budget.
    [Test]
    public async Task Large_messages_that_rules_change_for_each_subscription_are_forwarded()
    {
        var fixture = CreateChanging(subscriptions: 2, budget: 300_000);
        var source = fixture.CreateQueue("source", "topic");
        SendLarge(source, count: 2, size: 120_000);

        for (var i = 1; i <= 2; i++)
        {
            fixture.Forward();
            await Assert.That(ForwardingFixture.Peek(source).Length).IsEqualTo(2 - i);

            // One of the default rule and one of the other rule.
            await Assert.That(Drain(fixture.Get("topic/Subscriptions/sub-0"))).IsEqualTo(2);
            await Assert.That(Drain(fixture.Get("topic/Subscriptions/sub-1"))).IsEqualTo(2);
        }

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    // Each of the five subscriptions gets a changed copy, so together they need more than the limit, however much is free.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Message_that_can_never_fit_does_not_block_its_source(bool isMemoryUsed)
    {
        var fixture = CreateChanging(subscriptions: 5, budget: Limit);
        var source = fixture.CreateQueue("source", "topic");
        SendLarge(source, count: 1, size: 240_000);
        SendLarge(source, count: 1, size: 100);
        var others = isMemoryUsed ? Limit - fixture.Broker.Memory.UsedInBytes - 10_000 : 0;
        fixture.Broker.Memory.Add(others);

        fixture.Forward();

        await AssertTooLargeAsync(fixture, "source");
        await Assert.That(ForwardingFixture.Peek(source)).IsEmpty();
        await Assert.That(fixture.Broker.ConnectionTimers.Created.Any(timer => timer.IsSet)).IsFalse();

        // The message is not a sign that the budget is used, so clients can go on.
        await Assert.That(fixture.Broker.Memory.RefusalCount).IsEqualTo(0);
        for (var i = 0; i < 5; i++)
        {
            await Assert.That(Drain(fixture.Get($"topic/Subscriptions/sub-{i}"))).IsEqualTo(2);
        }

        await Assert.That(Drain(fixture.GetFailed("source"))).IsEqualTo(1);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(others);
    }

    // Until then, nobody can tell how much the message needs.
    [Test]
    public async Task Message_that_can_never_fit_waits_while_others_use_more_than_the_budget()
    {
        var fixture = CreateChanging(subscriptions: 5, budget: Limit);
        var source = fixture.CreateQueue("source", "topic");
        SendLarge(source, count: 1, size: 240_000);
        fixture.Broker.Memory.Add(2 * Limit);

        fixture.Forward();
        await Assert.That(ForwardingFixture.Peek(source).Length).IsEqualTo(1);

        fixture.Broker.Memory.Release(2 * Limit);
        fixture.Forward();

        await AssertTooLargeAsync(fixture, "source");
        await Assert.That(ForwardingFixture.Peek(source)).IsEmpty();
    }

    [Test]
    public async Task Message_that_can_never_fit_does_not_block_the_transfers_of_an_entity()
    {
        var fixture = CreateChanging(subscriptions: 5, budget: Limit);
        var via = fixture.CreateQueue("via");
        BrokerFixture.Require(via.AddTransfer("topic", new EncodedMessage(new byte[240_000], default), default));
        BrokerFixture.Require(via.AddTransfer("topic", new EncodedMessage(new byte[100], default), default));

        fixture.Forward();

        await AssertTooLargeAsync(fixture, "via");
        await Assert.That(fixture.GetInfo("via").TransferMessageCount).IsEqualTo(0);
        await Assert.That(Drain(fixture.Get("topic/Subscriptions/sub-0"))).IsEqualTo(2);
    }

    // The id arrives on another connection while the rules are evaluated, so the message needs no room after all.
    [Test]
    public async Task Message_that_can_never_fit_and_became_a_duplicate_is_forwarded()
    {
        ForwardingFixture? fixture = null;
        var isSent = false;
        fixture = CreateChanging(subscriptions: 5, budget: Limit, requiresDuplicateDetection: true, onEvaluate: () =>
        {
            if (!isSent)
            {
                isSent = true;
                fixture!.Send("topic", "original", messageId: "1");
            }
        });
        var source = fixture.CreateQueue("source", "topic");
        BrokerFixture.Require(source.Enqueue(CreateLarge(fixture, messageId: "1"), new SendOptions { MessageId = "1" }).Error);

        fixture.Forward();

        await Assert.That(isSent).IsTrue();
        await Assert.That(ForwardingFixture.Peek(source)).IsEmpty();
        await Assert.That(fixture.GetInfo("source").TransferDeadLetterMessageCount).IsEqualTo(0);
        await Assert.That(Drain(fixture.Get("topic/Subscriptions/sub-0"))).IsEqualTo(2);
    }

    // Each subscription needs more than the limit for as long as the other one holds the message, and nobody can receive it from them.
    [Test]
    public async Task Sources_that_share_a_message_do_not_wait_for_each_other()
    {
        var fixture = CreateChanging(subscriptions: 4, budget: Limit);
        fixture.Subscribe("shared", "first", "topic");
        fixture.Subscribe("shared", "second", "topic");
        BrokerFixture.Require(
            fixture.Broker.GetEntity("shared").Enqueue(new EncodedMessage(new byte[240_000], default), default).Error);

        var received = 0;
        for (var round = 0; round < 2; round++)
        {
            fixture.Forward();
            for (var i = 0; i < 4; i++)
            {
                received += Drain(fixture.Get($"topic/Subscriptions/sub-{i}"));
            }
        }

        await Assert.That(received).IsEqualTo(16);
        foreach (var name in (string[])["first", "second"])
        {
            await Assert.That(fixture.GetInfo($"shared/Subscriptions/{name}").TransferDeadLetterMessageCount).IsEqualTo(0);
        }

        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
    }

    // Another forward goes above the limit and back during the attempt. Trying again at once could make the two wake each other forever.
    [Test]
    public async Task Message_that_met_another_forward_waits_for_the_timer()
    {
        ForwardingFixture? fixture = null;
        var isOtherActive = false;
        fixture = CreateChanging(subscriptions: 1, budget: Limit, onEvaluate: () =>
        {
            if (!isOtherActive)
            {
                isOtherActive = true;
                fixture!.Broker.Memory.Add(2 * Limit);

                // Read once, for the log, when the topic counts the refusal.
                fixture.Broker.ConnectionTimers.OnGetTimestamp = () =>
                {
                    fixture.Broker.ConnectionTimers.OnGetTimestamp = null;
                    fixture.Broker.Memory.Release(2 * Limit);
                };
            }
        });
        var source = fixture.CreateQueue("source", "topic");
        SendLarge(source, count: 1, size: 1_000);

        await Assert.That(fixture.Forward()).IsEqualTo(1);

        await Assert.That(ForwardingFixture.Peek(source).Length).IsEqualTo(1);
        await Assert.That(fixture.Broker.ConnectionTimers.Created.Single().Wait).IsEqualTo(TimeSpan.FromSeconds(1));

        fixture.Broker.ConnectionClock.Advance(TimeSpan.FromSeconds(1));
        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(source)).IsEmpty();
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

    // The clock for retries never moves here either.
    [Test]
    [Arguments(20)]
    [Arguments(100)]
    public async Task Many_sources_are_emptied_when_their_forwarders_run_at_the_same_time(int sources)
    {
        var fixture = new ForwardingFixture(runForwarders: true, memoryBudgetInBytes: Limit);
        var targets = SubscribeTwoTargets(fixture);
        var sinks = targets.Select(target =>
        {
            var sink = new NumberSink();
            var consumer = BrokerFixture.Require(target.AddConsumer(sink, new ConsumerOptions(ReceiveMode.ReceiveAndDelete)));
            consumer.UpdateCredit(1_000_000, drain: false);

            return sink;
        }).ToArray();
        var sent = FillSources(fixture, sources, size: 100);

        using var timeout = new CancellationTokenSource(TestLimit);
        while (sinks.Any(sink => sink.Received.Count < sent) || fixture.Broker.Memory.UsedInBytes > 0)
        {
            await Task.Delay(1, timeout.Token);
        }

        foreach (var sink in sinks)
        {
            await Assert.That(sink.Received.Count).IsEqualTo(sent);
        }
    }

    /// <summary>Creates a source with a message that its destination has no memory for.</summary>
    private static ForwardingFixture CreateWithoutMemory()
    {
        var fixture = new ForwardingFixture(memoryBudgetInBytes: Limit);
        fixture.CreateQueue(new QueueDescription("target") { RequiresDuplicateDetection = true });
        fixture.CreateQueue("source", "target");
        fixture.CreateQueue("via");
        fixture.Send("source", messageId: "1");
        fixture.Broker.Memory.Add(2 * Limit);

        return fixture;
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

    /// <summary>Creates a topic whose subscriptions each have the default rule and one that changes the message.</summary>
    private static ForwardingFixture CreateChanging(
        int subscriptions, long budget, bool requiresDuplicateDetection = false, Action? onEvaluate = null)
    {
        var rules = 0;
        var fixture = new ForwardingFixture(
            ruleCompiler: new FakeRuleCompiler(_ =>
            {
                var rule = TopicFixture.Set("Rule", $"{rules++}");

                return new BrokerResult<IRuleEvaluator>(default, new FakeRuleEvaluator(message =>
                {
                    onEvaluate?.Invoke();

                    return rule.Evaluate(message);
                }));
            }),
            memoryBudgetInBytes: budget);
        BrokerFixture.Require(fixture.Namespace.CreateTopic(
            new TopicDescription("topic") { RequiresDuplicateDetection = requiresDuplicateDetection }));
        for (var i = 0; i < subscriptions; i++)
        {
            fixture.Subscribe("topic", $"sub-{i}");
            BrokerFixture.Require(fixture.Namespace.CreateRule("topic", $"sub-{i}", new RuleDescription("change", new SqlFilter("fake"))));
        }

        return fixture;
    }

    private static EncodedMessage CreateLarge(ForwardingFixture fixture, string messageId) => fixture.Broker.Properties.SetProperties(
        new EncodedMessage(new byte[240_000], default),
        new FakeMessagePropertyReader(system: new Dictionary<string, PropertyValue> { ["MessageId"] = PropertyValue.FromString(messageId) }));

    /// <summary>Checks that the only message that failed is the large one, with a reason that names the budget.</summary>
    private static async Task AssertTooLargeAsync(ForwardingFixture fixture, string source)
    {
        var failed = ForwardingFixture.Peek(fixture.GetFailed(source)).Single();
        await Assert.That(failed.Message.Bytes.Length).IsGreaterThanOrEqualTo(240_000);
        await Assert.That(fixture.GetReason(failed)).IsEqualTo((
            "MessageSizeExceeded",
            "The destination needs more memory for the message and its copies than the whole memory budget of 1000000 bytes."));
    }

    private static void SendLarge(MessageEntity source, int count, int size)
    {
        for (var i = 0; i < count; i++)
        {
            BrokerFixture.Require(source.Enqueue(new EncodedMessage(new byte[size], default), default).Error);
        }
    }

    /// <summary>Fills the budget through several queues, and then lets them forward to the topic.</summary>
    private static int FillSources(ForwardingFixture fixture, int count, int size)
    {
        var sources = Enumerable.Range(0, count).Select(i => fixture.CreateQueue($"source-{i}")).ToArray();
        var sent = 0;
        while (sources[sent % count].Enqueue(new EncodedMessage(new byte[size], default), default).Error.IsSuccess)
        {
            sent++;
        }

        for (var i = 0; i < count; i++)
        {
            fixture.Update($"source-{i}", queue => queue with { ForwardTo = "topic" });
        }

        return sent;
    }

    /// <summary>Fills the budget with messages for a topic, and returns how many it accepted.</summary>
    private static int FillTopic(ForwardingFixture fixture, int size, SendOptions options, string topic = "topic")
    {
        var entity = fixture.Broker.GetEntity(topic);
        var sent = 0;
        while (entity.Enqueue(new EncodedMessage(new byte[size], default), options).Error.IsSuccess)
        {
            sent++;
        }

        return sent;
    }

    /// <summary>Creates the topic with two subscriptions that each forward to a queue of their own.</summary>
    private static MessageEntity[] SubscribeTwoTargets(ForwardingFixture fixture)
    {
        MessageEntity[] targets = [fixture.CreateQueue("target-1"), fixture.CreateQueue("target-2")];
        fixture.Subscribe("topic", "first", "target-1");
        fixture.Subscribe("topic", "second", "target-2");

        return targets;
    }

    /// <summary>Receives until nothing arrives any more, and checks that everything did. The clock never moves, so no timer helps.</summary>
    private static async Task AssertEmptiesAsync(
        ForwardingFixture fixture, MessageEntity[] targets, int expected, long mostUsed = long.MaxValue)
    {
        var received = 0;
        int last;
        do
        {
            fixture.Forward();
            await Assert.That(fixture.Broker.Memory.UsedInBytes).IsLessThanOrEqualTo(mostUsed);
            last = targets.Sum(Drain);
            received += last;
        }
        while (last > 0);

        await Assert.That(received).IsEqualTo(expected);
        await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(0);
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
