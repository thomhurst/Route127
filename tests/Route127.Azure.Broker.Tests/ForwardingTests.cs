using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

// Unless a test names another source, its expected result comes from
// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-auto-forwarding
public class ForwardingTests
{
    [Test]
    [Arguments("target")]
    [Arguments("TARGET")]
    [Arguments("sb://localhost/target")]
    public async Task Queue_forwards_to_a_queue(string forwardTo)
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        var source = fixture.CreateQueue("source", forwardTo);

        var message = fixture.Send("source");
        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(target).Single().Message).IsSameReferenceAs(message);
        await Assert.That(ForwardingFixture.Peek(source)).IsEmpty();
        await Assert.That(source.SizeInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Queue_forwards_to_a_topic_which_applies_its_rules()
    {
        var fixture = new ForwardingFixture();
        var all = fixture.Subscribe("topic", "all");
        BrokerFixture.Require(fixture.Namespace.CreateSubscription(
            new SubscriptionDescription("topic", "none"), new RuleDescription("rule", new FalseFilter())));
        fixture.CreateQueue("source", "topic");

        fixture.Send("source");
        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(all).Length).IsEqualTo(1);
        await Assert.That(ForwardingFixture.Peek(fixture.Get("topic/Subscriptions/none"))).IsEmpty();
    }

    [Test]
    public async Task Subscription_forwards_to_a_queue_and_to_a_topic()
    {
        var fixture = new ForwardingFixture();
        var queue = fixture.CreateQueue("queue");
        var last = fixture.Subscribe("second", "sub");
        fixture.Subscribe("first", "to-queue", "queue");
        fixture.Subscribe("first", "to-topic", "second");

        fixture.Send("first");
        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(queue).Length).IsEqualTo(1);
        await Assert.That(ForwardingFixture.Peek(last).Length).IsEqualTo(1);

        // The topic gives back the size of a message when its last subscription lets go of it.
        await Assert.That(((TopicEntity)fixture.Broker.GetEntity("first")).Size.Bytes).IsEqualTo(0);
    }

    [Test]
    public async Task Send_returns_before_the_message_is_forwarded()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        fixture.CreateQueue("source", "target");

        fixture.Send("source");
        fixture.Send("source");

        await Assert.That(ForwardingFixture.Peek(target)).IsEmpty();
        await Assert.That(fixture.Broker.WaitingForwarders).IsEqualTo(1);
        await Assert.That(fixture.GetInfo("source")).Member(info => info.TransferMessageCount, count => count.IsEqualTo(2))
            .And.Member(info => info.ActiveMessageCount, count => count.IsEqualTo(0));
    }

    [Test]
    public async Task Forwarded_message_has_a_new_number_and_time_and_keeps_its_first_number()
    {
        var fixture = new ForwardingFixture();
        var last = fixture.Subscribe("topic", "sub");
        var target = fixture.CreateQueue("target", "topic");
        fixture.Send("target");
        fixture.Forward();
        fixture.CreateQueue("source", "target");
        for (var i = 0; i < 5; i++)
        {
            BrokerFixture.Require(fixture.Get("source").Enqueue(
                fixture.CreateMessage($"{i}"), new SendOptions { ScheduledEnqueueTime = DateTimeOffset.MaxValue }).Error);
        }

        fixture.Send("source", "sixth");
        fixture.Broker.Clock.Advance(TimeSpan.FromSeconds(3));
        fixture.Forward();

        var forwarded = ForwardingFixture.Peek(last)[1];
        await Assert.That(ForwardingFixture.GetBody(forwarded)).IsEqualTo("sixth");
        await Assert.That(forwarded.SequenceNumber).IsEqualTo(2);
        await Assert.That(forwarded.EnqueuedSequenceNumber).IsEqualTo(6);
        await Assert.That(forwarded.EnqueuedTime).IsEqualTo(fixture.Broker.Clock.GetUtcNow());
        await Assert.That(forwarded.DeliveryCount).IsEqualTo(0);
        await Assert.That(forwarded.DeadLetterSource).IsNull();
        await Assert.That(target.SizeInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Messages_arrive_in_order_also_when_there_are_more_than_one_run_handles()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        fixture.CreateQueue("source", "target");
        for (var i = 0; i < 250; i++)
        {
            fixture.Send("source", $"{i}");
        }

        // 100 messages for each run, so that other work gets a turn.
        await Assert.That(fixture.Forward()).IsEqualTo(3);

        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(Enumerable.Range(0, 250).Select(i => $"{i}"), CollectionOrdering.Matching);
        await Assert.That(fixture.Broker.WaitingForwarders).IsEqualTo(0);
    }

    [Test]
    public async Task Scheduled_message_of_a_topic_is_forwarded_at_its_time()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        fixture.Subscribe("topic", "sub", "target");
        fixture.Send("topic", scheduled: fixture.Broker.Clock.GetUtcNow().AddHours(1));
        fixture.Forward();
        await Assert.That(ForwardingFixture.Peek(target)).IsEmpty();

        fixture.Broker.Clock.Advance(TimeSpan.FromHours(1));
        fixture.Forward();

        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(["body"]);
        await Assert.That(fixture.GetInfo("topic").SizeInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Scheduled_message_is_forwarded_at_its_time()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        fixture.CreateQueue("source", "target");
        var time = fixture.Broker.Clock.GetUtcNow().AddMinutes(10);
        fixture.Send("source", scheduled: time);

        fixture.Broker.Clock.Advance(TimeSpan.FromMinutes(10) - TimeSpan.FromMilliseconds(1));
        await Assert.That(fixture.Forward()).IsEqualTo(0);
        await Assert.That(fixture.GetInfo("source").ScheduledMessageCount).IsEqualTo(1);

        fixture.Broker.Clock.Advance(TimeSpan.FromMilliseconds(1));
        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(target).Single().EnqueuedTime).IsEqualTo(time);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Destination_checks_for_duplicates(bool isTopic)
    {
        var fixture = new ForwardingFixture();
        MessageEntity target;
        if (isTopic)
        {
            BrokerFixture.Require(fixture.Namespace.CreateTopic(new TopicDescription("target") { RequiresDuplicateDetection = true }));
            target = fixture.Subscribe("target", "sub");
        }
        else
        {
            target = fixture.CreateQueue(new QueueDescription("target") { RequiresDuplicateDetection = true });
        }

        var source = fixture.CreateQueue("source", "target");
        fixture.Send("source", "first", messageId: "a");
        fixture.Send("source", "duplicate", messageId: "a");
        fixture.Send("source", "second", messageId: "b");
        fixture.Forward();

        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(["first", "second"], CollectionOrdering.Matching);
        await Assert.That(source.SizeInBytes).IsEqualTo(0);
        await Assert.That(fixture.GetInfo("source").TransferDeadLetterMessageCount).IsEqualTo(0);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/samples/Sample21_AutoForwardIntoSession.md
    [Test]
    public async Task Destination_with_sessions_uses_the_session_of_the_message()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue(new QueueDescription("target") { RequiresSession = true });
        fixture.Subscribe("topic", "sub", "target");
        fixture.Send("topic", "1", sessionId: "a");
        fixture.Send("topic", "2", sessionId: "b");
        fixture.Send("topic", "3", sessionId: "a");
        fixture.Forward();

        var destination = new OutgoingDelivery[10];
        var count = BrokerFixture.Require(target.Peek(0, "a", destination));

        await Assert.That(destination[..count].Select(ForwardingFixture.GetBody)).IsEquivalentTo(["1", "3"], CollectionOrdering.Matching);
    }

    // Unconfirmed: a recording shows the service accepting a queue with both settings.
    [Test]
    public async Task Source_with_sessions_forwards_too_also_what_a_receiver_releases()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        var source = fixture.CreateQueue(new QueueDescription("source") { RequiresSession = true });
        fixture.Send("source", "1", sessionId: "a");
        fixture.Send("source", "2", sessionId: "b");
        var held = BrokerFixture.Require(await source.Sessions!.AcceptAsync("a", TimeSpan.Zero, default));
        var consumer = BrokerFixture.Require(source.AddConsumer(new RecordingDeliverySink(), new ConsumerOptions(ReceiveMode.PeekLock, held)));
        consumer.UpdateCredit(1, drain: false);

        fixture.Update("source", queue => queue with { ForwardTo = "target" });
        fixture.Forward();
        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(["2"]);

        held.Release();
        fixture.Forward();

        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(["2", "1"], CollectionOrdering.Matching);
        await Assert.That(((SessionManager)source.Sessions).Count).IsEqualTo(0);
        await Assert.That((await source.Sessions.AcceptAsync(null, TimeSpan.Zero, default)).Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
    }

    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-dead-letter-queues
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Dead_lettered_message_is_forwarded_with_its_source_and_reason(bool isSubscription)
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        var last = fixture.CreateQueue("last");
        string path;
        if (isSubscription)
        {
            fixture.Subscribe("topic", "sub", deadLettersTo: "target");
            path = "topic/Subscriptions/sub";
            fixture.Send("topic", "first");
        }
        else
        {
            path = fixture.CreateQueue("source", deadLettersTo: "target").Path;
            fixture.Send("source", "first");
        }

        var entity = fixture.Get(path);
        var (sink, consumer) = BrokerFixture.Receive(entity, credit: 1, ReceiveMode.PeekLock);
        BrokerFixture.Require(entity.Settle(sink.Deliveries[0].LockToken, new Settlement(SettlementKind.Abandon)));
        consumer.UpdateCredit(1, drain: false);
        BrokerFixture.Require(entity.Settle(
            sink.Deliveries[^1].LockToken,
            new Settlement(SettlementKind.DeadLetter) { DeadLetterReason = "reason", DeadLetterDescription = "description" }));
        fixture.Forward();

        var forwarded = ForwardingFixture.Peek(target).Single();
        await Assert.That(forwarded.DeadLetterSource).IsEqualTo(path);
        await Assert.That(forwarded.DeliveryCount).IsEqualTo(0);
        await Assert.That(forwarded.EnqueuedSequenceNumber).IsEqualTo(1);
        await Assert.That(fixture.GetReason(forwarded)).IsEqualTo(("reason", "description"));
        await Assert.That(fixture.GetInfo(path).DeadLetterMessageCount).IsEqualTo(0);

        // Later hops keep the source.
        fixture.Update("target", queue => queue with { ForwardTo = "last" });
        fixture.Forward();
        await Assert.That(ForwardingFixture.Peek(last).Single().DeadLetterSource).IsEqualTo(path);
    }

    [Test]
    public async Task Message_that_failed_too_often_is_forwarded_from_the_dead_letter_subqueue()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        var source = fixture.CreateQueue(new QueueDescription("source") { MaxDeliveryCount = 1, ForwardDeadLetteredMessagesTo = "target" });
        fixture.Send("source");
        var (sink, _) = BrokerFixture.Receive(source, credit: 1, ReceiveMode.PeekLock);

        BrokerFixture.Require(source.Settle(sink.Deliveries.Single().LockToken, new Settlement(SettlementKind.Abandon)));
        fixture.Forward();

        await Assert.That(fixture.GetReason(ForwardingFixture.Peek(target).Single()).Reason).IsEqualTo("MaxDeliveryCountExceeded");
    }

    [Test]
    public async Task Receiver_of_a_source_is_closed_and_a_new_one_refused_but_peek_works()
    {
        var fixture = new ForwardingFixture();
        fixture.CreateQueue("target");
        var source = fixture.CreateQueue("source");
        var (sink, _) = BrokerFixture.Receive(source, credit: 1);
        var (deadLetterSink, _) = BrokerFixture.Receive(source.DeadLetterQueue!, credit: 1);

        fixture.Update("source", queue => queue with { ForwardTo = "target" });
        fixture.Send("source");

        await Assert.That(sink.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(sink.Deliveries).IsEmpty();
        await Assert.That(source.AddConsumer(new RecordingDeliverySink(), default).Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(source.ReceiveBySequenceNumber([1], ReceiveMode.PeekLock, null, new OutgoingDelivery[1]).Error.Code)
            .IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(source.DeleteMessages(1, DateTimeOffset.MaxValue, null).Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(ForwardingFixture.Peek(source).Length).IsEqualTo(1);

        // The other setting has the same effect on the dead-letter subqueue, and only there.
        await Assert.That(deadLetterSink.ClosedReasons).IsEmpty();
        fixture.Update("source", queue => queue with { ForwardTo = "", ForwardDeadLetteredMessagesTo = "target" });
        await Assert.That(deadLetterSink.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(source.DeadLetterQueue!.AddConsumer(new RecordingDeliverySink(), default).Error.Code)
            .IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(source.AddConsumer(new RecordingDeliverySink(), default).IsSuccess).IsTrue();
        await Assert.That(fixture.GetFailed("source").AddConsumer(new RecordingDeliverySink(), default).IsSuccess).IsTrue();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Receiver_of_failed_transfers_is_told_when_its_topic_goes_away(bool isClosed)
    {
        var fixture = new ForwardingFixture();
        fixture.Broker.CreateTopic("topic");
        var (sink, _) = BrokerFixture.Receive(fixture.GetFailed("topic"), credit: 1);

        if (isClosed)
        {
            fixture.Broker.Broker.Close();
        }
        else
        {
            BrokerFixture.Require(fixture.Namespace.DeleteTopic("topic"));
        }

        await Assert.That(sink.ClosedReasons.Single().Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
    }

    [Test]
    public async Task Caller_that_waits_for_a_session_is_refused_when_forwarding_starts()
    {
        var fixture = new ForwardingFixture();
        fixture.CreateQueue("target");
        var source = fixture.CreateQueue(new QueueDescription("source") { RequiresSession = true });
        var accept = source.Sessions!.AcceptAsync(null, TimeSpan.FromMinutes(1), default);

        fixture.Update("source", queue => queue with { ForwardTo = "target" });

        await Assert.That((await accept).Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
    }

    // Unconfirmed: https://github.com/thomhurst/Route127/issues/33.
    [Test]
    public async Task Messages_that_are_there_when_the_settings_are_added_are_forwarded()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        var dead = fixture.CreateQueue("dead");
        var source = fixture.CreateQueue("source");
        fixture.SendAndDeadLetter("source", "dead");
        fixture.Send("source", "locked");
        var (sink, _) = BrokerFixture.Receive(source, credit: 1, ReceiveMode.PeekLock);
        fixture.Send("source", "ready");

        fixture.Update("source", queue => queue with { ForwardTo = "target", ForwardDeadLetteredMessagesTo = "dead" });
        fixture.Forward();
        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(["ready"]);
        await Assert.That(ForwardingFixture.PeekBodies(dead)).IsEquivalentTo(["dead"]);

        // The receiver is gone, but still has its lock.
        BrokerFixture.Require(source.Settle(sink.Deliveries.Single().LockToken, new Settlement(SettlementKind.Release)));
        fixture.Forward();
        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(["ready", "locked"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Locked_message_is_forwarded_when_its_lock_ends()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        var source = fixture.CreateQueue("source");
        fixture.Send("source");
        BrokerFixture.Receive(source, credit: 1, ReceiveMode.PeekLock);
        fixture.Update("source", queue => queue with { ForwardTo = "target" });

        await Assert.That(fixture.Forward()).IsEqualTo(0);
        fixture.Broker.Clock.Advance(TimeSpan.FromMinutes(1));
        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(target).Single().DeliveryCount).IsEqualTo(0);
    }

    // Unconfirmed, see docs/compatibility.md
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Deferred_message_stays_deferred_and_can_be_received_when_forwarding_ends(bool deferAfterForwardingStarts)
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        var source = fixture.CreateQueue("source");
        fixture.Send("source", "deferred");
        var (sink, consumer) = BrokerFixture.Receive(source, credit: 1, ReceiveMode.PeekLock);
        consumer.Close();
        if (deferAfterForwardingStarts)
        {
            StartForwarding();
            Defer();
        }
        else
        {
            Defer();
            StartForwarding();
        }

        fixture.Send("source", "ready");
        fixture.Forward();

        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(["ready"]);
        var kept = ForwardingFixture.Peek(source).Single();
        await Assert.That(kept.State).IsEqualTo(MessageState.Deferred);
        var destination = new OutgoingDelivery[1];
        await Assert.That(source.ReceiveBySequenceNumber([kept.SequenceNumber], ReceiveMode.PeekLock, null, destination).Error.Code)
            .IsEqualTo(BrokerErrorCode.NotAllowed);

        fixture.Update("source", queue => queue with { ForwardTo = "" });

        BrokerFixture.Require(source.ReceiveBySequenceNumber([kept.SequenceNumber], ReceiveMode.PeekLock, null, destination).Error);
        BrokerFixture.Require(source.Settle(destination[0].LockToken, new Settlement(SettlementKind.Complete)));
        await Assert.That(source.SizeInBytes).IsEqualTo(0);

        void StartForwarding() => fixture.Update("source", queue => queue with { ForwardTo = "target" });

        void Defer() => BrokerFixture.Require(
            source.Settle(sink.Deliveries.Single().LockToken, new Settlement(SettlementKind.Defer)));
    }

    [Test]
    public async Task Messages_that_have_not_moved_are_available_when_the_setting_is_removed()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        var source = fixture.CreateQueue("source", "target");
        fixture.Send("source");

        fixture.Update("source", queue => queue with { ForwardTo = "" });
        fixture.Forward();
        var (sink, _) = BrokerFixture.Receive(source, credit: 2);
        fixture.Send("source");
        fixture.Forward();

        await Assert.That(sink.Deliveries.Count).IsEqualTo(2);
        await Assert.That(ForwardingFixture.Peek(target)).IsEmpty();
    }

    [Test]
    public async Task Changed_destination_gets_the_messages_that_have_not_moved()
    {
        var fixture = new ForwardingFixture();
        var first = fixture.CreateQueue("first");
        var second = fixture.CreateQueue("second");
        fixture.CreateQueue("source", "first");
        fixture.Send("source", "1");
        fixture.Forward();
        fixture.Send("source", "2");

        fixture.Update("source", queue => queue with { ForwardTo = "second" });
        fixture.Forward();

        await Assert.That(ForwardingFixture.PeekBodies(first)).IsEquivalentTo(["1"]);
        await Assert.That(ForwardingFixture.PeekBodies(second)).IsEquivalentTo(["2"]);
    }

    // Unconfirmed: https://github.com/thomhurst/Route127/issues/33.
    [Test]
    [Arguments("ReceiveDisabled")]
    [Arguments("SendDisabled")]
    public async Task Source_whose_status_stops_receivers_keeps_its_messages(string status)
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        fixture.CreateQueue("source", "target");
        fixture.Send("source");
        fixture.Update("source", queue => queue with { Status = status });

        fixture.Forward();
        await Assert.That(ForwardingFixture.Peek(target).Length).IsEqualTo(status == "SendDisabled" ? 1 : 0);

        fixture.Update("source", queue => queue with { Status = "Active" });
        fixture.Forward();
        await Assert.That(ForwardingFixture.Peek(target).Length).IsEqualTo(1);
    }

    [Test]
    public async Task Message_on_its_way_cannot_be_peeked_and_is_counted_once()
    {
        // The rule runs while the message is between the two entities.
        ForwardingFixture? fixture = null;
        var peeked = -1;
        var info = default(EntityRuntimeInfo);
        var evaluator = new FakeRuleEvaluator(_ =>
        {
            peeked = ForwardingFixture.Peek(fixture!.Get("source")).Length;
            info = fixture.GetInfo("source");

            return new RuleEvaluation(RuleOutcome.Match, null, null);
        });
        fixture = new ForwardingFixture(ruleCompiler: FakeRuleCompiler.Returning(evaluator));
        fixture.Broker.CreateTopic();
        fixture.Broker.CreateSubscription(rule: new RuleDescription("rule", new SqlFilter("fake")));
        fixture.CreateQueue("source", "topic");

        fixture.Send("source");
        fixture.Forward();

        await Assert.That(peeked).IsEqualTo(0);
        await Assert.That(info.TransferMessageCount).IsEqualTo(1);
        await Assert.That(info.ActiveMessageCount).IsEqualTo(0);
        await Assert.That(ForwardingFixture.Peek(fixture.Get("topic/Subscriptions/sub")).Length).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Message_whose_source_changes_on_the_way_is_delivered_once_to_the_old_destination(bool isDeleted)
    {
        ForwardingFixture? fixture = null;
        var evaluator = new FakeRuleEvaluator(_ =>
        {
            if (isDeleted)
            {
                BrokerFixture.Require(fixture!.Namespace.DeleteQueue("source"));
            }
            else
            {
                fixture!.Update("source", queue => queue with { ForwardTo = "other" });
            }

            return new RuleEvaluation(RuleOutcome.Match, null, null);
        });
        fixture = new ForwardingFixture(ruleCompiler: FakeRuleCompiler.Returning(evaluator));
        var other = fixture.CreateQueue("other");
        fixture.Broker.CreateTopic();
        fixture.Broker.CreateSubscription(rule: new RuleDescription("rule", new SqlFilter("fake")));
        fixture.CreateQueue("source", "topic");

        fixture.Send("source");
        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(fixture.Get("topic/Subscriptions/sub")).Length).IsEqualTo(1);
        await Assert.That(ForwardingFixture.Peek(other)).IsEmpty();
    }

    [Test]
    public async Task Entity_without_forwarding_never_runs_a_forwarder()
    {
        var fixture = new ForwardingFixture();
        fixture.CreateQueue("queue");
        fixture.SendAndDeadLetter("queue");
        fixture.Send("queue");

        await Assert.That(fixture.Broker.WaitingForwarders).IsEqualTo(0);
    }
}
