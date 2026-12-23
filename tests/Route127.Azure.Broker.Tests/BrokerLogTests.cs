using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Azure.Broker.Tests;

/// <summary>What the broker logs, and that it never logs under an entity lock.</summary>
public class BrokerLogTests
{
    private static TimeSpan HangLimit => TestWait.Limit;

    private readonly RecordingLogger _logger = new();
    private readonly FakeTimeProvider _clock = new();
    private readonly FakeTimeProvider _connectionClock = new();

    [Test]
    public async Task Changes_of_entities_are_information()
    {
        var entities = CreateBroker().Namespace;

        BrokerFixture.Require(entities.CreateQueue(new QueueDescription("orders")));
        BrokerFixture.Require(entities.UpdateQueue(new QueueDescription("orders")));
        BrokerFixture.Require(entities.CreateTopic(new TopicDescription("events")));
        BrokerFixture.Require(entities.UpdateTopic(new TopicDescription("events")));
        BrokerFixture.Require(entities.CreateSubscription(new SubscriptionDescription("events", "audit"), null));
        BrokerFixture.Require(entities.UpdateSubscription(new SubscriptionDescription("events", "audit")));
        BrokerFixture.Require(entities.DeleteSubscription("events", "audit"));
        BrokerFixture.Require(entities.DeleteTopic("events"));
        BrokerFixture.Require(entities.DeleteQueue("orders"));
        entities.DeleteQueue("orders");

        await Assert.That(_logger.Entries.Select(entry => $"{entry.Level} {entry.Text[..entry.Text.IndexOf(". [", StringComparison.Ordinal)]}")).IsEquivalentTo(
        [
            "Information Created Queue orders", "Information Updated Queue orders",
            "Information Created Topic events", "Information Updated Topic events",
            "Information Created Subscription events/Subscriptions/audit", "Information Updated Subscription events/Subscriptions/audit",
            "Information Deleted Subscription events/Subscriptions/audit", "Information Deleted Topic events", "Information Deleted Queue orders",
        ]);
    }

    [Test]
    public async Task Deletion_of_an_idle_entity_is_information()
    {
        var entities = CreateBroker().Namespace;
        var idle = TimeSpan.FromMinutes(5);
        BrokerFixture.Require(entities.CreateQueue(new QueueDescription("orders") { AutoDeleteOnIdle = idle }));
        BrokerFixture.Require(entities.CreateTopic(new TopicDescription("events")));
        BrokerFixture.Require(entities.CreateSubscription(new SubscriptionDescription("events", "audit") { AutoDeleteOnIdle = idle }, null));
        BrokerFixture.Require(entities.CreateTopic(new TopicDescription("news") { AutoDeleteOnIdle = idle }));

        _clock.Advance(idle);

        await Assert.That(_logger.GetTexts(LogLevel.Information).Where(text => text.StartsWith("Deleted", StringComparison.Ordinal))
            .Select(text => text[..text.IndexOf(". [", StringComparison.Ordinal)]))
            .IsEquivalentTo(["Deleted Queue orders", "Deleted Subscription events/Subscriptions/audit", "Deleted Topic news"]);
    }

    [Test]
    public async Task Used_memory_budget_is_logged_once_and_again_when_there_is_room()
    {
        var memory = new MemoryBudget(1000) { Logger = _logger };
        memory.TryReserve(950);

        for (var i = 0; i < 3; i++)
        {
            memory.RecordRefusal(BrokerErrorCode.ServerBusy);
        }

        await WaitForWarningsAsync(1);
        await Assert.That(_logger.GetTexts(LogLevel.Warning)[0]).StartsWith("The memory budget of 1000 bytes is used.");

        // Nobody has to send again before this is logged.
        memory.Release(100);

        await WaitForWarningsAsync(2);
        await Assert.That(_logger.GetTexts(LogLevel.Warning)[1]).StartsWith("Memory usage is below 900 bytes again.");
    }

    [Test]
    public async Task Memory_budget_that_is_used_again_and_again_is_logged_at_most_once_a_minute()
    {
        var memory = CreateSmallBudget();
        await FillAndEmptyAsync(memory);

        for (var i = 0; i < 3; i++)
        {
            memory.RecordRefusal(BrokerErrorCode.ServerBusy);
            memory.Release(100);
            memory.TryReserve(100);
        }

        _connectionClock.Advance(TimeSpan.FromMinutes(1));
        memory.RecordRefusal(BrokerErrorCode.ServerBusy);

        await WaitForWarningsAsync(3);
        await Assert.That(_logger.GetTexts(LogLevel.Warning).Length).IsEqualTo(3);
        await Assert.That(_logger.GetTexts(LogLevel.Warning)[2]).StartsWith("The memory budget of 1000 bytes is used.").And.Contains("at most one a minute: 3.");
    }

    // The limit keeps the warning back when the budget is used again. A refusal after that minute has to log it.
    [Test]
    public async Task Memory_budget_that_stays_used_is_logged_after_the_minute()
    {
        var memory = CreateSmallBudget();
        await FillAndEmptyAsync(memory);
        memory.RecordRefusal(BrokerErrorCode.ServerBusy);

        _connectionClock.Advance(TimeSpan.FromMinutes(1));
        memory.RecordRefusal(BrokerErrorCode.ServerBusy);

        await WaitForWarningsAsync(3);
        await Assert.That(_logger.GetTexts(LogLevel.Warning)[2]).StartsWith("The memory budget of 1000 bytes is used.").And.Contains("at most one a minute: 0.");
    }

    // Clients can cause refusals as fast as they like, so those that cannot log anything must not use the thread pool.
    [Test]
    public async Task Refusals_while_the_warning_is_kept_back_do_not_try_to_log()
    {
        var attempts = 0;
        var memory = new MemoryBudget(1000)
        {
            Logger = _logger,
            ConnectionClock = _connectionClock,
            QueueLog = budget =>
            {
                attempts++;
                budget.LogState();
            },
        };
        memory.TryReserve(950);
        await FillAndEmptyAsync(memory);
        await Assert.That(attempts).IsEqualTo(2);

        for (var i = 0; i < 1000; i++)
        {
            memory.RecordRefusal(BrokerErrorCode.ServerBusy);
        }

        await Assert.That(attempts).IsEqualTo(2);

        _connectionClock.Advance(TimeSpan.FromMinutes(1));
        memory.RecordRefusal(BrokerErrorCode.ServerBusy);

        await Assert.That(attempts).IsEqualTo(3);
        await Assert.That(_logger.GetTexts(LogLevel.Warning)[2]).StartsWith("The memory budget of 1000 bytes is used.");
    }

    // FakeTimeProvider rings timers inside each read. A read on another thread can make Advance return before they have rung.
    [Test]
    public async Task Memory_budget_is_logged_without_reading_the_clock_on_another_thread()
    {
        var clock = new ThreadRecordingClock();
        var memory = CreateSmallBudget(clock);
        clock.Expect(Environment.CurrentManagedThreadId);

        memory.RecordRefusal(BrokerErrorCode.ServerBusy);

        await WaitForWarningsAsync(1);
        await Assert.That(clock.CallsFromOtherThreads).IsEqualTo(0);
    }

    // The timers that such a read rings take the locks of the broker.
    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    [Arguments("subscription")]
    [Arguments("rule")]
    [Arguments("session state")]
    public async Task Refusal_for_memory_reads_the_clock_without_a_lock(string operation)
    {
        const int Limit = 1_000_000;
        var clock = new ThreadRecordingClock();
        var properties = new FakeMessagePropertyReaderFactory();
        var broker = new Broker(
            new BrokerClocks(_clock, clock), new FakeMessageRewriter(properties), properties, BrokerFixture.CreateRuleCompiler(),
            memoryBudgetInBytes: Limit, logger: _logger);
        var entities = broker.Namespace;
        BrokerFixture.Require(entities.CreateTopic(new TopicDescription("events")));
        BrokerFixture.Require(entities.CreateSubscription(new SubscriptionDescription("events", "audit"), null));
        BrokerFixture.Require(entities.CreateQueue(new QueueDescription("sessions") { RequiresSession = true }));
        broker.TryGetEntity("sessions", out var queue);
        var held = BrokerFixture.Require(await queue!.Sessions!.AcceptAsync("a", TimeSpan.Zero, CancellationToken.None));

        // The warning is kept back after this, which is when every refusal reads the clock.
        broker.Memory.Add(Limit);
        broker.Memory.RecordRefusal(BrokerErrorCode.ServerBusy);
        await WaitForWarningsAsync(1);
        broker.Memory.Release(Limit);
        await WaitForWarningsAsync(2);
        broker.Memory.Add(Limit);

        var reads = 0;
        var blockedReads = 0;
        clock.OnRead = () =>
        {
            reads++;

            // Each takes one of the locks.
            var other = Task.Run(() =>
            {
                entities.DeleteQueue("missing");
                queue.Peek(0, sessionId: null, new OutgoingDelivery[1]);
            });
            if (!other.Wait(TestWait.Limit))
            {
                blockedReads++;
            }
        };
        var error = operation switch
        {
            "queue" => entities.CreateQueue(new QueueDescription("new")).Error,
            "topic" => entities.CreateTopic(new TopicDescription("new")).Error,
            "subscription" => entities.CreateSubscription(new SubscriptionDescription("events", "new"), null).Error,
            "rule" => entities.CreateRule("events", "audit", new RuleDescription("new", new TrueFilter())),
            _ => queue.Sessions.SetState("a", new byte[100], held),
        };
        clock.OnRead = null;

        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        await Assert.That(reads).IsEqualTo(1);
        await Assert.That(blockedReads).IsEqualTo(0);
    }

    [Test]
    // Filling the queue takes one more refusal.
    [Arguments(false, 4)]
    [Arguments(true, 2)]
    public async Task Full_entity_is_logged_at_most_once_a_minute(bool isTopic, int unlogged)
    {
        var broker = CreateBroker();
        if (isTopic)
        {
            BrokerFixture.Require(broker.Namespace.CreateTopic(new TopicDescription("full") { MaxSizeInMegabytes = 1024 }));
            BrokerFixture.Require(broker.Namespace.CreateSubscription(new SubscriptionDescription("full", "sub"), null));
        }
        else
        {
            BrokerFixture.Require(broker.Namespace.CreateQueue(new QueueDescription("full") { MaxSizeInMegabytes = 1024 }));
        }

        broker.TryGetEntity("full", out var entity);
        var size = entity is TopicEntity topic ? topic.Size : null;
        size?.Add(1024L * 1024 * 1024, 0);
        if (entity is MessageEntity queue)
        {
            FillQueue(queue);
        }

        for (var i = 0; i < 3; i++)
        {
            await Assert.That(BrokerFixture.Send(entity!).Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        }

        await Assert.That(_logger.GetTexts(LogLevel.Warning).Single()).StartsWith("full is full and refuses messages. Its limit is 1073741824 bytes.");

        _connectionClock.Advance(TimeSpan.FromMinutes(1));
        BrokerFixture.Send(entity!);

        await Assert.That(_logger.GetTexts(LogLevel.Warning).Length).IsEqualTo(2);
        await Assert.That(_logger.GetTexts(LogLevel.Warning)[1]).Contains($"at most one a minute: {unlogged}.");
    }

    [Test]
    public async Task Rewriter_that_throws_is_an_error_and_the_message_is_dead_lettered_without_a_reason()
    {
        var entity = CreateQueue(new CallbackRewriter { OnApply = () => throw new InvalidOperationException("broken") });

        AbandonOnce(entity);

        await Assert.That(entity.DeadLetterQueue!.PeekOne().SequenceNumber).IsEqualTo(1);
        var error = _logger.GetTexts(LogLevel.Error).Single();
        await Assert.That(error).Contains("The reason MaxDeliveryCountExceeded could not be added to a message of queue.");
        await Assert.That(error).Contains("InvalidOperationException: broken");
    }

    [Test]
    public async Task Rewriter_that_refuses_is_a_warning()
    {
        var entity = CreateQueue(new CallbackRewriter { Error = new BrokerError(BrokerErrorCode.InvalidArgument) });

        AbandonOnce(entity);

        await Assert.That(entity.DeadLetterQueue!.PeekOne().SequenceNumber).IsEqualTo(1);
        await Assert.That(_logger.GetTexts(LogLevel.Error)).IsEmpty();
        await Assert.That(_logger.GetTexts(LogLevel.Warning).Single())
            .StartsWith("The reason MaxDeliveryCountExceeded does not fit in a message of queue: InvalidArgument.");
    }

    [Test]
    public async Task Refused_reason_is_logged_at_most_once_a_minute_for_each_queue()
    {
        var rewriter = new CallbackRewriter { Error = new BrokerError(BrokerErrorCode.InvalidArgument) };
        var entity = CreateQueue(rewriter);
        for (var i = 0; i < 3; i++)
        {
            AbandonOnce(entity);
        }

        await Assert.That(_logger.GetTexts(LogLevel.Warning).Single()).Contains("at most one a minute: 0.");

        AbandonOnce(CreateQueue(rewriter));
        await Assert.That(_logger.GetTexts(LogLevel.Warning).Length).IsEqualTo(2);

        _connectionClock.Advance(TimeSpan.FromMinutes(1));
        AbandonOnce(entity);

        await Assert.That(_logger.GetTexts(LogLevel.Warning).Length).IsEqualTo(3);
        await Assert.That(_logger.GetTexts(LogLevel.Warning)[2]).Contains("at most one a minute: 2.");
    }

    [Test]
    public async Task Refused_reason_of_a_topic_is_logged_at_most_once_a_minute()
    {
        var rewriter = new CallbackRewriter { Error = new BrokerError(BrokerErrorCode.InvalidArgument) };
        var broker = CreateBroker(rewriter);
        BrokerFixture.Require(broker.Namespace.CreateTopic(new TopicDescription("events")));
        BrokerFixture.Require(broker.Namespace.CreateSubscription(new SubscriptionDescription("events", "audit") { RequiresSession = true }, null));
        broker.TryGetEntity("events", out var topic);

        for (var i = 0; i < 3; i++)
        {
            BrokerFixture.Require(BrokerFixture.Send(topic!));
        }

        await Assert.That(_logger.GetTexts(LogLevel.Warning).Single())
            .StartsWith("The reason Session ID is null does not fit in a message of events: InvalidArgument.");

        _connectionClock.Advance(TimeSpan.FromMinutes(1));
        BrokerFixture.Require(BrokerFixture.Send(topic!));

        await Assert.That(_logger.GetTexts(LogLevel.Warning).Length).IsEqualTo(2);
        await Assert.That(_logger.GetTexts(LogLevel.Warning)[1]).Contains("at most one a minute: 2.");
    }

    [Test]
    public async Task Move_that_throws_is_an_error_and_not_an_exception()
    {
        var entity = CreateQueue();
        entity.DeadLetterQueue!.AddConsumer(new BrokenSink(), new ConsumerOptions(ReceiveMode.PeekLock)).Value!.UpdateCredit(1, drain: false);

        AbandonOnce(entity);

        var error = _logger.GetTexts(LogLevel.Error).Single();
        await Assert.That(error).StartsWith("Message 1 of queue could not be moved to the dead-letter queue.");
        await Assert.That(error).Contains("InvalidOperationException: broken sink");

        // The delivery failed after the move, so the message is only in the subqueue.
        await Assert.That(entity.SizeInBytes).IsEqualTo(0);
        var info = entity.GetRuntimeInfo()!.Value;
        await Assert.That((info.ActiveMessageCount, info.DeadLetterMessageCount)).IsEqualTo((0L, 1L));
        await Assert.That(entity.DeadLetterQueue!.PeekOne().SequenceNumber).IsEqualTo(1);
    }

    [Test]
    public async Task Message_that_could_not_be_moved_stays_locked_and_counted()
    {
        var memory = new MemoryBudget(long.MaxValue);
        var entity = CreateQueue(size: new EntitySize(memory));
        BrokerFixture.Require(BrokerFixture.Send(entity));
        Lock(entity);
        var (used, size) = (memory.UsedInBytes, entity.SizeInBytes);

        // No real message does this. Null makes the move throw before it changes anything.
        entity.DeadLetter(1, null!, reason: null, description: null);

        await Assert.That(_logger.GetTexts(LogLevel.Error).Single()).StartsWith("Message 1 of queue could not be moved to the dead-letter queue.");
        await Assert.That((memory.UsedInBytes, entity.SizeInBytes)).IsEqualTo((used, size));
        var info = entity.GetRuntimeInfo()!.Value;
        await Assert.That((info.ActiveMessageCount, info.DeadLetterMessageCount)).IsEqualTo((1L, 0L));
        var sink = new RecordingDeliverySink();
        entity.AddConsumer(sink, new ConsumerOptions(ReceiveMode.PeekLock)).Value!.UpdateCredit(1, drain: false);
        await Assert.That(sink.Deliveries).IsEmpty();
    }

    [Test]
    public async Task Dead_lettering_is_debug_and_leaves_out_the_reason_of_the_client()
    {
        var entity = CreateQueue(maxDeliveryCount: 1);
        entity.Enqueue(TestMessages.CreateText(), default);
        entity.Settle(Lock(entity), new Settlement(SettlementKind.DeadLetter) { DeadLetterReason = "secret", DeadLetterDescription = "secret" });
        AbandonOnce(entity);

        await Assert.That(_logger.Entries.Select(entry => entry.Level)).IsEquivalentTo([LogLevel.Debug, LogLevel.Debug]);
        await Assert.That(_logger.Entries[0].Text).StartsWith("Moved message 1 of queue to its dead-letter queue: a receiver asked for it.");
        await Assert.That(_logger.Entries[1].Text).StartsWith("Moved message 2 of queue to its dead-letter queue: MaxDeliveryCountExceeded.");
        await Assert.That(_logger.Entries.Any(entry => entry.Text.Contains("secret", StringComparison.Ordinal))).IsFalse();
    }

    [Test]
    [Arguments(false, "Removed 3 expired messages from queue.")]
    [Arguments(true, "Moved message 1 of queue to its dead-letter queue: TTLExpiredException.")]
    public async Task Expired_messages_are_debug(bool isDeadLettered, string expected)
    {
        var entity = CreateQueue(deadLettersExpired: isDeadLettered);
        for (var i = 0; i < 3; i++)
        {
            entity.Enqueue(TestMessages.CreateText(), new SendOptions { TimeToLive = TimeSpan.FromMinutes(1) });
        }

        _clock.Advance(TimeSpan.FromMinutes(2));
        entity.AddConsumer(new RecordingDeliverySink(), new ConsumerOptions(ReceiveMode.PeekLock)).Value!.UpdateCredit(1, drain: false);

        await Assert.That(_logger.Entries.Count).IsEqualTo(isDeadLettered ? 3 : 1);
        await Assert.That(_logger.Entries.All(entry => entry.Level == LogLevel.Debug)).IsTrue();
        await Assert.That(_logger.Entries[0].Text).StartsWith(expected);
    }

    [Test]
    public async Task Message_that_a_subscription_dead_letters_at_once_is_debug()
    {
        var broker = CreateBroker();
        BrokerFixture.Require(broker.Namespace.CreateTopic(new TopicDescription("events")));
        BrokerFixture.Require(broker.Namespace.CreateSubscription(new SubscriptionDescription("events", "audit") { RequiresSession = true }, null));
        broker.TryGetEntity("events", out var topic);

        BrokerFixture.Require(BrokerFixture.Send(topic!));

        await Assert.That(_logger.GetTexts(LogLevel.Debug).Single())
            .StartsWith("Stored 1 messages for events/Subscriptions/audit directly in its dead-letter queue.");
    }

    [Test]
    public async Task Forwarded_message_is_debug()
    {
        var fixture = new ForwardingFixture(logger: _logger);
        fixture.CreateQueue("target");
        fixture.CreateQueue("source", forwardTo: "target");
        fixture.Send("source", "secret");

        fixture.Forward();

        await Assert.That(_logger.GetTexts(LogLevel.Debug).Single()).StartsWith("Forwarded message 1 of source to target.");
        await Assert.That(_logger.Entries.Any(entry => entry.Text.Contains("secret", StringComparison.Ordinal))).IsFalse();
    }

    [Test]
    [Arguments(false, "EntityNotFound")]
    [Arguments(true, "Session ID is null")]
    public async Task Message_that_cannot_be_forwarded_is_debug(bool exists, string reason)
    {
        var fixture = new ForwardingFixture(logger: _logger);
        fixture.CreateQueue(new QueueDescription("target") { RequiresSession = true });
        fixture.CreateQueue("source", forwardTo: "target");
        if (!exists)
        {
            BrokerFixture.Require(fixture.Namespace.DeleteQueue("target"));
        }

        fixture.Send("source");
        fixture.Forward();

        await Assert.That(_logger.GetTexts(LogLevel.Debug).Single())
            .StartsWith($"Message 1 of source could not be forwarded to target and moved to a dead-letter queue: {reason}.");
    }

    [Test]
    public async Task Exception_while_forwarding_is_an_error()
    {
        var fixture = new ForwardingFixture(logger: _logger, ruleCompiler: FakeRuleCompiler.Returning(
            new FakeRuleEvaluator(_ => throw new InvalidOperationException("The rule is broken."))));
        fixture.Subscribe("target", "sub");
        BrokerFixture.Require(fixture.Namespace.CreateRule("target", "sub", new RuleDescription("broken", new SqlFilter("fake"))));
        fixture.CreateQueue("source", forwardTo: "target");
        fixture.Send("source");

        fixture.Forward();

        var error = _logger.GetTexts(LogLevel.Error).Single();
        await Assert.That(error).StartsWith("Forwarding message 1 of source to target failed unexpectedly.");
        await Assert.That(error).Contains("InvalidOperationException: The rule is broken.");
        await Assert.That(ForwardingFixture.Peek(fixture.GetFailed("source")).Length).IsEqualTo(1);
    }

    // The move runs on the thread pool, where an exception would end the process.
    [Test]
    public async Task Failed_forward_whose_move_throws_is_an_error()
    {
        var entity = CreateQueue();
        BrokerFixture.Require(BrokerFixture.Send(entity));

        // No real message does this. Null makes the move throw before it changes anything.
        var isMoved = entity.FailTransfer(1, null!, isUndeliverable: true, now: 0);

        await Assert.That(isMoved).IsFalse();
        await Assert.That(_logger.GetTexts(LogLevel.Error).Single()).StartsWith("Message 1 of queue could not be moved to the dead-letter queue.");
        await Assert.That(entity.GetRuntimeInfo()!.Value.DeadLetterMessageCount).IsEqualTo(0);
    }

    [Test]
    public async Task Forwarding_logs_nothing_under_an_entity_lock()
    {
        ForwardingFixture? fixture = null;
        var underLock = 0;
        _logger.Logging = () =>
        {
            foreach (var path in new[] { "source", "target" })
            {
                if (fixture!.Broker.Broker.TryGetEntity(path, out var entity) && ((MessageEntity)entity).SyncRoot.IsHeldByCurrentThread)
                {
                    underLock++;
                }
            }
        };
        fixture = new ForwardingFixture(logger: _logger);
        fixture.CreateQueue("target");
        fixture.CreateQueue("source", forwardTo: "target");

        fixture.Send("source");
        fixture.Forward();
        BrokerFixture.Require(fixture.Namespace.DeleteQueue("target"));
        fixture.Send("source");
        fixture.Forward();

        await Assert.That(_logger.GetTexts(LogLevel.Debug).Length).IsEqualTo(2);
        await Assert.That(underLock).IsEqualTo(0);
    }

    [Test]
    public async Task Nothing_is_logged_under_an_entity_lock()
    {
        MessageEntity? entity = null;
        var underLock = 0;
        _logger.Logging = () =>
        {
            if (entity!.SyncRoot.IsHeldByCurrentThread || entity.DeadLetterQueue!.SyncRoot.IsHeldByCurrentThread)
            {
                underLock++;
            }
        };
        var rewriter = new CallbackRewriter();
        entity = CreateQueue(rewriter, deadLettersExpired: false);

        AbandonOnce(entity);
        rewriter.Error = new BrokerError(BrokerErrorCode.InvalidArgument);
        AbandonOnce(entity);
        rewriter.OnApply = () => throw new InvalidOperationException("broken");
        AbandonOnce(entity);
        entity.Enqueue(TestMessages.CreateText(), default);
        entity.Settle(Lock(entity), new Settlement(SettlementKind.DeadLetter));
        entity.Enqueue(TestMessages.CreateText(), new SendOptions { TimeToLive = TimeSpan.FromMinutes(1) });
        _clock.Advance(TimeSpan.FromMinutes(2));
        entity.AddConsumer(new RecordingDeliverySink(), new ConsumerOptions(ReceiveMode.PeekLock));
        FillQueue(entity);
        BrokerFixture.Send(entity);
        entity.DeadLetterQueue!.AddConsumer(new BrokenSink(), new ConsumerOptions(ReceiveMode.PeekLock));

        // 3 moves with a result of the rewriter, a settlement, an expired message and a full queue.
        await Assert.That(_logger.Entries.Count).IsEqualTo(8);
        await Assert.That(underLock).IsEqualTo(0);
    }

    [Test]
    public async Task Broken_logger_does_not_make_an_operation_fail()
    {
        _logger.Failure = new InvalidOperationException("broken logger");
        var broker = CreateBroker();
        BrokerFixture.Require(broker.Namespace.CreateQueue(new QueueDescription("orders") { MaxDeliveryCount = 1 }));
        broker.TryGetEntity("orders", out var entity);

        AbandonOnce((MessageEntity)entity!);

        await Assert.That(((MessageEntity)entity!).DeadLetterQueue!.PeekOne().SequenceNumber).IsEqualTo(1);
    }

    private Broker CreateBroker(IMessageRewriter? rewriter = null)
    {
        var properties = new FakeMessagePropertyReaderFactory();

        return new Broker(
            new BrokerClocks(_clock, _connectionClock), rewriter ?? new FakeMessageRewriter(properties), properties, BrokerFixture.CreateRuleCompiler(),
            logger: _logger);
    }

    private MessageEntity CreateQueue(IMessageRewriter? rewriter = null, int maxDeliveryCount = 1, bool deadLettersExpired = false,
        EntitySize? size = null)
    {
        var description = new QueueDescription("queue")
        {
            MaxDeliveryCount = maxDeliveryCount, DeadLetteringOnMessageExpiration = deadLettersExpired, MaxSizeInMegabytes = 1024,
        };

        return new MessageEntity(
            id: 1, "queue", EntityKind.Queue, new EntitySettings(EntityDefaults.Fill(description, maxMessageSizeInKilobytes: 256)),
            new BrokerClocks(_clock, _connectionClock), rewriter ?? BrokerFixture.CreateRewriter(),
            EntityFixture.CreateForwarding(new BrokerClocks(_clock, _connectionClock)), EntityTimes.GetTicks(_clock), size ?? TestSize.Create(), logger: _logger);
    }

    private static Guid Lock(MessageEntity entity)
    {
        var sink = new RecordingDeliverySink();
        var consumer = entity.AddConsumer(sink, new ConsumerOptions(ReceiveMode.PeekLock)).Value!;
        consumer.UpdateCredit(1, drain: false);
        consumer.Close();

        return sink.Deliveries.Single().LockToken;
    }

    /// <summary>Sends a message and lets one delivery of it fail.</summary>
    private static void AbandonOnce(MessageEntity entity)
    {
        BrokerFixture.Require(BrokerFixture.Send(entity));
        BrokerFixture.Require(entity.Settle(Lock(entity), new Settlement(SettlementKind.Abandon)));
    }

    /// <summary>Makes a queue full without storing 1 GB. Its size is private, so it is counted through messages that share their bytes.</summary>
    private static void FillQueue(MessageEntity entity)
    {
        var message = TestMessages.CreateText(new string('x', 200 * 1024));
        while (entity.Enqueue(message, default).Error.IsSuccess)
        {
        }

        while (BrokerFixture.Send(entity).IsSuccess)
        {
        }
    }

    private MemoryBudget CreateSmallBudget(TimeProvider? connectionClock = null)
    {
        var memory = new MemoryBudget(1000) { Logger = _logger, ConnectionClock = connectionClock ?? _connectionClock };
        memory.TryReserve(950);

        return memory;
    }

    /// <summary>Causes the first two warnings, and leaves 950 bytes in use.</summary>
    private async Task FillAndEmptyAsync(MemoryBudget memory)
    {
        memory.RecordRefusal(BrokerErrorCode.ServerBusy);
        await WaitForWarningsAsync(1);
        memory.Release(100);
        await WaitForWarningsAsync(2);
        memory.TryReserve(100);
    }

    private async Task WaitForWarningsAsync(int count)
    {
        using var hang = new CancellationTokenSource(HangLimit);
        while (_logger.GetTexts(LogLevel.Warning).Length < count)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(10), hang.Token);
        }
    }

    /// <summary>Counts how often a thread other than the expected one asks for the time.</summary>
    private sealed class ThreadRecordingClock : FakeTimeProvider
    {
        private volatile int _expectedThread;
        private int _callsFromOtherThreads;

        /// <summary>Called for each read, on the thread that reads.</summary>
        public Action? OnRead { get; set; }

        public int CallsFromOtherThreads => Volatile.Read(ref _callsFromOtherThreads);

        public void Expect(int thread)
        {
            _expectedThread = thread;
            Volatile.Write(ref _callsFromOtherThreads, 0);
        }

        public override long GetTimestamp()
        {
            if (Environment.CurrentManagedThreadId != _expectedThread)
            {
                Interlocked.Increment(ref _callsFromOtherThreads);
            }

            OnRead?.Invoke();

            return base.GetTimestamp();
        }
    }

    private sealed class BrokenSink : IDeliverySink
    {
        public bool TryDeliver(in OutgoingDelivery delivery) => throw new InvalidOperationException("broken sink");

        public void OnDrained()
        {
        }

        public void OnClosed(BrokerError reason)
        {
        }
    }
}
