using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

// Which subqueue gets a message, and the reasons that are not documented, are unconfirmed: see docs/compatibility.md.
public class ForwardingFailureTests
{
    /// <summary>The memory budget of <see cref="CreateBusy"/>.</summary>
    private const long BusyLimit = 1_000_000;

    private const string MaxHopsReason = "MaxTransferHopCountExceeded";

    // The reason and the text: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-dead-letter-queues
    private const string MaxHopsDescription =
        "The maximum number of allowed hops when forwarding between queues exceeded the limit. This value is set to 4.";

    [Test]
    public async Task Chain_of_six_queues_ends_at_the_fifth()
    {
        var fixture = new ForwardingFixture();
        string? next = null;
        foreach (var name in (string[])["f", "e", "d", "c", "b", "a"])
        {
            fixture.CreateQueue(name, next);
            next = name;
        }

        fixture.Send("a");
        fixture.Forward();

        var message = ForwardingFixture.Peek(fixture.Get("e").DeadLetterQueue!).Single();
        await Assert.That(fixture.GetReason(message)).IsEqualTo((MaxHopsReason, MaxHopsDescription));
        await Assert.That(message.EnqueuedSequenceNumber).IsEqualTo(1);
        await AssertCountsAsync(fixture, "a", "b", "c", "d", "f");
    }

    [Test]
    public async Task Chain_of_five_queues_is_not_too_long()
    {
        var fixture = new ForwardingFixture();
        string? next = null;
        foreach (var name in (string[])["e", "d", "c", "b", "a"])
        {
            fixture.CreateQueue(name, next);
            next = name;
        }

        fixture.Send("a");
        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(fixture.Get("e")).Length).IsEqualTo(1);
    }

    // The service accepts such a queue: https://github.com/thomhurst/Route127/issues/33
    [Test]
    public async Task Queue_that_forwards_to_itself_dead_letters_each_message_once()
    {
        var fixture = new ForwardingFixture();
        var queue = fixture.CreateQueue("queue");
        fixture.Update("queue", description => description with { ForwardTo = "queue" });

        fixture.Send("queue", "1");
        fixture.Send("queue", "2");
        fixture.Forward();

        await Assert.That(ForwardingFixture.PeekBodies(queue.DeadLetterQueue!)).IsEquivalentTo(["1", "2"], CollectionOrdering.Matching);
        await Assert.That(ForwardingFixture.Peek(queue)).IsEmpty();
        await Assert.That(ForwardingFixture.Peek(queue.DeadLetterQueue!).Select(message => fixture.GetReason(message).Reason!))
            .IsEquivalentTo([MaxHopsReason, MaxHopsReason]);
    }

    [Test]
    public async Task Circle_of_two_queues_dead_letters_each_message_once()
    {
        var fixture = new ForwardingFixture();
        var first = fixture.CreateQueue("first");
        var second = fixture.CreateQueue("second", "first");
        fixture.Update("first", queue => queue with { ForwardTo = "second" });

        fixture.Send("first", "1");
        fixture.Send("second", "2");
        fixture.Forward();

        // Four hops lead back to where each started.
        await Assert.That(ForwardingFixture.PeekBodies(first.DeadLetterQueue!)).IsEquivalentTo(["1"]);
        await Assert.That(ForwardingFixture.PeekBodies(second.DeadLetterQueue!)).IsEquivalentTo(["2"]);
        await Assert.That(ForwardingFixture.Peek(first).Length + ForwardingFixture.Peek(second).Length).IsEqualTo(0);
    }

    // Also a dead letter that is forwarded has a hop. Otherwise this would never end.
    [Test]
    public async Task Queue_that_forwards_everything_to_itself_ends_in_the_transfer_subqueue()
    {
        var fixture = new ForwardingFixture();
        var queue = fixture.CreateQueue("queue");
        fixture.Update("queue", description => description with { ForwardTo = "queue", ForwardDeadLetteredMessagesTo = "queue" });

        fixture.Send("queue");
        fixture.Forward();

        var message = ForwardingFixture.Peek(fixture.GetFailed("queue")).Single();
        await Assert.That(fixture.GetReason(message)).IsEqualTo((MaxHopsReason, MaxHopsDescription));
        await Assert.That(ForwardingFixture.Peek(queue).Length + ForwardingFixture.Peek(queue.DeadLetterQueue!).Length).IsEqualTo(0);
    }

    [Test]
    [Arguments("missing", "EntityNotFound", false)]
    [Arguments("missing", "EntityNotFound", true)]
    [Arguments("disabled", "EntityDisabled", false)]
    [Arguments("disabled", "EntityDisabled", true)]
    [Arguments("full", "QuotaExceeded", false)]
    [Arguments("full", "QuotaExceeded", true)]
    [Arguments("full queue", "QuotaExceeded", false)]
    [Arguments("full queue", "QuotaExceeded", true)]
    [Arguments("too large", "MessageSizeExceeded", false)]
    [Arguments("too large", "MessageSizeExceeded", true)]
    [Arguments("broken rule", "InternalError", false)]
    public async Task Message_that_the_destination_refuses_goes_to_the_transfer_subqueue(string problem, string reason, bool isDeadLetter)
    {
        var fixture = new ForwardingFixture(ruleCompiler: FakeRuleCompiler.Returning(
            new FakeRuleEvaluator(_ => throw new InvalidOperationException("The rule is broken."))));
        fixture.Subscribe("target", "sub");
        var topic = fixture.Broker.GetEntity("target");
        var source = fixture.CreateQueue("source", isDeadLetter ? null : "target", isDeadLetter ? "target" : null);
        var body = "body";
        switch (problem)
        {
            case "missing":
                BrokerFixture.Require(fixture.Namespace.DeleteTopic("target"));
                break;
            case "disabled":
                BrokerFixture.Require(fixture.Namespace.UpdateTopic(new TopicDescription("target") { Status = "SendDisabled" }));
                break;
            case "full":
                BrokerFixture.Require(topic.Enqueue(TopicFixture.CreateLarge(1024), default).Error);
                break;
            case "full queue":
                BrokerFixture.Require(fixture.Namespace.DeleteTopic("target"));
                BrokerFixture.Require(fixture.CreateQueue("target").Enqueue(TopicFixture.CreateLarge(1024), default).Error);
                break;
            case "too large":
                body = new string('x', (256 * 1024) + 1);
                break;
            case "broken rule":
                BrokerFixture.Require(fixture.Namespace.CreateRule("target", "sub", new RuleDescription("broken", new SqlFilter("fake"))));
                break;
        }

        if (isDeadLetter)
        {
            fixture.SendAndDeadLetter("source", body);
        }
        else
        {
            fixture.Send("source", body);
        }

        fixture.Forward();

        var failed = fixture.GetFailed("source");
        var message = ForwardingFixture.Peek(failed).Single();
        await Assert.That(ForwardingFixture.GetBody(message)).IsEqualTo(body);
        await Assert.That(fixture.GetReason(message).Reason).IsEqualTo(reason);
        await Assert.That(fixture.GetReason(message).Description).IsNotEmpty();
        await Assert.That(fixture.GetInfo("source")).IsEqualTo(fixture.GetInfo("source") with
        {
            ActiveMessageCount = 0, DeadLetterMessageCount = 0, TransferMessageCount = 0, TransferDeadLetterMessageCount = 1,
            SizeInBytes = body.Length,
        });

        // It stays there when the destination is repaired.
        fixture.Update("source", queue => queue with { MaxDeliveryCount = 5 });
        fixture.Broker.Clock.Advance(TimeSpan.FromDays(30));
        await Assert.That(fixture.Forward()).IsEqualTo(0);
        await Assert.That(ForwardingFixture.Peek(failed).Length).IsEqualTo(1);
        await Assert.That(ForwardingFixture.Peek(source).Length).IsEqualTo(0);
    }

    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-auto-forwarding
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Message_without_the_session_that_the_destination_needs_is_dead_lettered(bool isDeadLetter)
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue(new QueueDescription("target") { RequiresSession = true });
        var source = fixture.CreateQueue("source", isDeadLetter ? null : "target", isDeadLetter ? "target" : null);
        if (isDeadLetter)
        {
            fixture.SendAndDeadLetter("source");
        }
        else
        {
            fixture.Send("source");
        }

        fixture.Forward();

        // A dead letter can only go to the other subqueue.
        var message = ForwardingFixture.Peek(isDeadLetter ? fixture.GetFailed("source") : source.DeadLetterQueue!).Single();
        await Assert.That(fixture.GetReason(message)).IsEqualTo(
            ("Session ID is null", "Session enabled entity doesn't allow a message whose session identifier is null."));
        await Assert.That(ForwardingFixture.Peek(target)).IsEmpty();
        await Assert.That(fixture.GetInfo("source").DeadLetterMessageCount).IsEqualTo(isDeadLetter ? 0 : 1);
    }

    [Test]
    public async Task Failure_of_one_message_does_not_stop_the_next_one()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue(new QueueDescription("target") { RequiresSession = true });
        fixture.CreateQueue("source", "target");
        fixture.Send("source", "1");
        fixture.Send("source", "2", sessionId: "a");
        fixture.Forward();

        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(["2"]);
    }

    [Test]
    public async Task Destination_without_memory_delays_messages_and_loses_none()
    {
        const long Limit = 1_000_000;
        var fixture = new ForwardingFixture(memoryBudgetInBytes: Limit);
        var target = fixture.CreateQueue(new QueueDescription("target") { RequiresDuplicateDetection = true });
        var source = fixture.CreateQueue("source", "target");
        fixture.Send("source", "1", messageId: "1");
        fixture.Send("source", "2", messageId: "2");

        // The ids need more memory than the source gives back.
        fixture.Broker.Memory.Add(2 * Limit);
        var used = fixture.Broker.Memory.UsedInBytes;
        fixture.Forward();
        var timer = fixture.Broker.ConnectionTimers.Created.Single();

        // It waits longer each time, up to 30 seconds, and starts no run in between.
        foreach (var seconds in (int[])[1, 2, 4, 8, 16, 30, 30])
        {
            await Assert.That(timer.Wait).IsEqualTo(TimeSpan.FromSeconds(seconds));
            await Assert.That(ForwardingFixture.PeekBodies(source)).IsEquivalentTo(["1", "2"], CollectionOrdering.Matching);
            await Assert.That(fixture.GetInfo("source").TransferMessageCount).IsEqualTo(2);
            await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
            fixture.Broker.ConnectionClock.Advance(TimeSpan.FromSeconds(seconds) - TimeSpan.FromMilliseconds(1));
            await Assert.That(fixture.Broker.WaitingForwarders).IsEqualTo(0);
            fixture.Broker.ConnectionClock.Advance(TimeSpan.FromMilliseconds(1));
            await Assert.That(fixture.Forward()).IsEqualTo(1);
        }

        // Memory that is freed ends the wait, without the timer.
        fixture.Broker.Memory.Release(2 * Limit);
        fixture.Forward();

        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(["1", "2"], CollectionOrdering.Matching);
        await Assert.That(ForwardingFixture.Peek(source)).IsEmpty();
        await Assert.That(fixture.GetInfo("source").TransferDeadLetterMessageCount).IsEqualTo(0);
        await Assert.That(timer.IsSet).IsFalse();
    }

    [Test]
    public async Task New_message_does_not_shorten_the_wait()
    {
        var fixture = CreateBusy();
        SendToBusy(fixture, "1");
        fixture.Forward();

        SendToBusy(fixture, "2");

        await Assert.That(fixture.Broker.WaitingForwarders).IsEqualTo(0);
        await Assert.That(fixture.Broker.ConnectionTimers.Created.Single().Wait).IsEqualTo(TimeSpan.FromSeconds(1));
    }

    [Test]
    public async Task New_settings_end_the_wait_for_a_busy_destination()
    {
        var fixture = CreateBusy();
        var other = fixture.CreateQueue("other");
        var source = fixture.Get("source");
        SendToBusy(fixture, "1");
        fixture.Forward();
        var timer = fixture.Broker.ConnectionTimers.Created.Single();
        await Assert.That(timer.IsSet).IsTrue();

        fixture.Update("source", queue => queue with { ForwardTo = "other" });
        fixture.Forward();
        await Assert.That(ForwardingFixture.PeekBodies(other)).IsEquivalentTo(["1"]);
        await Assert.That(timer.IsSet).IsFalse();

        // Without a destination, a receiver gets what waited.
        fixture.Update("source", queue => queue with { ForwardTo = "busy" });
        SendToBusy(fixture, "2");
        fixture.Forward();
        fixture.Update("source", queue => queue with { ForwardTo = "" });
        var (sink, _) = BrokerFixture.Receive(source, credit: 1);
        await Assert.That(sink.Deliveries.Count).IsEqualTo(1);
    }

    [Test]
    public async Task New_destination_during_an_attempt_gets_the_message_without_a_wait()
    {
        var fixture = CreateBusy();
        var other = fixture.CreateQueue("other");
        SendToBusy(fixture, "1");
        var isUpdated = false;
        fixture.Broker.Timers.OnNextRead = () =>
        {
            fixture.Update("source", queue => queue with { ForwardTo = "other" });
            isUpdated = true;
        };

        fixture.Forward();

        await Assert.That(isUpdated).IsTrue();
        await Assert.That(ForwardingFixture.PeekBodies(other)).IsEquivalentTo(["1"]);
        await Assert.That(fixture.Broker.ConnectionTimers.Created.Any(timer => timer.IsSet)).IsFalse();
    }

    // The receiver takes the message at the moment that the forwarder returns it.
    [Test]
    public async Task Lock_of_a_message_that_the_forwarder_returned_expires()
    {
        var fixture = CreateBusy();
        var source = fixture.Get("source");
        SendToBusy(fixture, "1");
        RecordingDeliverySink? sink = null;
        fixture.Broker.Timers.OnNextRead = () =>
        {
            fixture.Update("source", queue => queue with { ForwardTo = "" });
            (sink, _) = BrokerFixture.Receive(source, credit: 2, ReceiveMode.PeekLock);
        };

        fixture.Forward();
        await Assert.That(sink!.Deliveries.Count).IsEqualTo(1);
        await Assert.That(fixture.Broker.ConnectionTimers.Created.Any(timer => timer.IsSet)).IsFalse();

        fixture.Broker.Clock.Advance(TimeSpan.FromMinutes(1));

        await Assert.That(sink.Deliveries.Count).IsEqualTo(2);
        await Assert.That(sink.Deliveries[1].DeliveryCount).IsEqualTo(1);
    }

    [Test]
    public async Task Wait_for_an_old_destination_does_not_delay_messages_for_a_new_one()
    {
        var fixture = CreateBusy();
        var other = fixture.CreateQueue("other");
        SendToBusy(fixture, "1");
        fixture.Forward();

        // A receiver takes the message that waited, so there is none when the queue forwards again.
        fixture.Update("source", queue => queue with { ForwardTo = "" });
        var (sink, _) = BrokerFixture.Receive(fixture.Get("source"), credit: 1);
        await Assert.That(sink.Deliveries.Count).IsEqualTo(1);
        fixture.Update("source", queue => queue with { ForwardTo = "other" });

        SendToBusy(fixture, "2");
        fixture.Forward();

        await Assert.That(ForwardingFixture.PeekBodies(other)).IsEquivalentTo(["2"]);
    }

    [Test]
    public async Task Deleting_a_source_that_waits_stops_its_timer()
    {
        var fixture = CreateBusy();
        SendToBusy(fixture, "1");
        fixture.Forward();

        BrokerFixture.Require(fixture.Namespace.DeleteQueue("source"));

        await Assert.That(fixture.Broker.ConnectionTimers.Created.Single().IsSet).IsFalse();
        await Assert.That(fixture.Broker.WaitingForwarders).IsEqualTo(0);
    }

    [Test]
    public async Task Transfer_subqueue_works_like_the_dead_letter_subqueue()
    {
        var fixture = new ForwardingFixture();
        fixture.CreateQueue("target");
        var source = fixture.CreateQueue(new QueueDescription("source") { ForwardTo = "target", MaxDeliveryCount = 1 });
        BrokerFixture.Require(fixture.Namespace.DeleteQueue("target"));
        fixture.Send("source");
        fixture.Forward();

        var failed = fixture.GetFailed("SOURCE");
        await Assert.That(failed.Path).IsEqualTo("source/$Transfer/$DeadLetterQueue");
        await Assert.That(failed.Kind).IsEqualTo(EntityKind.TransferDeadLetterQueue);
        await Assert.That(failed.Id).IsGreaterThan(source.DeadLetterQueue!.Id);
        await Assert.That(failed.GetSendLimit().Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(failed.Enqueue(TestMessages.CreateText(), default).Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);

        // More failed deliveries than the limit of the queue do not move the message.
        var (sink, consumer) = BrokerFixture.Receive(failed, credit: 1, ReceiveMode.PeekLock);
        for (var i = 0; i < 3; i++)
        {
            BrokerFixture.Require(failed.Settle(sink.Deliveries[^1].LockToken, new Settlement(SettlementKind.Abandon)));
            consumer.UpdateCredit(1, drain: false);
        }

        var last = sink.Deliveries[^1];
        await Assert.That(last.DeliveryCount).IsEqualTo(3);
        await Assert.That(failed.Settle(last.LockToken, new Settlement(SettlementKind.DeadLetter)).Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(BrokerFixture.Require(failed.RenewLock(last.LockToken))).IsGreaterThan(fixture.Broker.Clock.GetUtcNow());
        BrokerFixture.Require(failed.Settle(last.LockToken, new Settlement(SettlementKind.Complete)));
        await Assert.That(fixture.GetInfo("source").TransferDeadLetterMessageCount).IsEqualTo(0);

        BrokerFixture.Require(fixture.Namespace.DeleteQueue("source"));
        await Assert.That(sink.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(source.GetTransferDeadLetterQueue()).IsSameReferenceAs(failed);
        await Assert.That(failed.AddConsumer(new RecordingDeliverySink(), default).Error.Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
    }

    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    [Arguments("topic/Subscriptions/sub")]
    public async Task Every_entity_has_one_transfer_subqueue(string path)
    {
        var fixture = new ForwardingFixture();
        fixture.CreateQueue("queue");
        fixture.Subscribe("topic", "sub");

        await Assert.That(fixture.GetFailed(path)).IsSameReferenceAs(fixture.GetFailed(path));
        await Assert.That(fixture.GetFailed(path).Path).IsEqualTo(path + "/$Transfer/$DeadLetterQueue");
        await Assert.That(fixture.Namespace.GetRuntimeInfo(path + "/$Transfer/$DeadLetterQueue")).IsNull();
    }

    private static async Task AssertCountsAsync(ForwardingFixture fixture, params string[] empty)
    {
        foreach (var name in empty)
        {
            var info = fixture.GetInfo(name);
            await Assert.That(info.ActiveMessageCount + info.DeadLetterMessageCount + info.TransferMessageCount + info.TransferDeadLetterMessageCount)
                .IsEqualTo(0);
        }
    }

    // The id needs more memory than the source gives back, and SendToBusy leaves none. It is never freed, so nothing but the timer or new
    // settings ends the wait.
    private static ForwardingFixture CreateBusy()
    {
        var fixture = new ForwardingFixture(memoryBudgetInBytes: BusyLimit);
        fixture.CreateQueue(new QueueDescription("busy") { RequiresDuplicateDetection = true });
        fixture.CreateQueue("source", "busy");

        return fixture;
    }

    /// <summary>Gives the source of <see cref="CreateBusy"/> a message when other data uses more than the budget.</summary>
    private static void SendToBusy(ForwardingFixture fixture, string body)
    {
        if (!fixture.Broker.Memory.IsAboveLimit)
        {
            fixture.Broker.Memory.Add(2 * BusyLimit);
        }

        // As from another entity that gives back enough, because a client is refused now.
        BrokerFixture.Require(fixture.Get("source").EnqueueForwarded(
            fixture.CreateMessage(body, messageId: body), default, new ForwardedValues(0, 0, null, new ForwardingCredit(BusyLimit))));
    }
}
