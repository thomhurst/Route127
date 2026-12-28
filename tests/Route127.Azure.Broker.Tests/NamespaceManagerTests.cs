using Route127.Testing;
using Route127.Tests.Shared;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

public class NamespaceManagerTests
{
    [Test]
    public async Task Names_keep_the_spelling_of_the_creation()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue("Orders/New");
        fixture.CreateTopic("Events");
        var subscription = fixture.CreateSubscription("EVENTS", "Audit");

        var updated = BrokerFixture.Require(fixture.Namespace.UpdateQueue(new QueueDescription("ORDERS/NEW") { MaxDeliveryCount = 3 }));
        var updatedSubscription = BrokerFixture.Require(fixture.Namespace.UpdateSubscription(new SubscriptionDescription("events", "AUDIT")));
        BrokerFixture.Require(fixture.Namespace.UpdateRule("events", "audit", new RuleDescription("$DEFAULT", new FalseFilter())));

        await Assert.That(updated.Name).IsEqualTo("Orders/New");
        await Assert.That(subscription.TopicName).IsEqualTo("Events");
        await Assert.That(updatedSubscription).IsEqualTo(subscription);
        await Assert.That(fixture.GetEntity("events/subscriptions/audit").Path).IsEqualTo("Events/Subscriptions/Audit");
        await Assert.That(fixture.Namespace.GetRule("events", "audit", "$default")!.Name).IsEqualTo("$Default");
    }

    [Test]
    public async Task Property_that_an_update_does_not_supply_keeps_its_value()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue("target");
        var queue = BrokerFixture.Require(fixture.Namespace.CreateQueue(new QueueDescription("queue")
        {
            AutoDeleteOnIdle = TimeSpan.FromHours(1),
            DefaultMessageTimeToLive = TimeSpan.FromDays(2),
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(1),
            EnableBatchedOperations = false,
            DeadLetteringOnMessageExpiration = true,
            LockDuration = TimeSpan.FromSeconds(45),
            MaxDeliveryCount = 8,
            MaxSizeInMegabytes = 2048,
            MaxMessageSizeInKilobytes = 512,
            RequiresDuplicateDetection = true,
            RequiresSession = true,
            UserMetadata = "metadata",
            Status = "SendDisabled",
            ForwardTo = "target",
            ForwardDeadLetteredMessagesTo = "target",
            AuthorizationRules = [new AuthorizationRule("rule", "", "", ["Send"])],
        }));
        fixture.CreateTopic();
        var topic = BrokerFixture.Require(fixture.Namespace.UpdateTopic(new TopicDescription("topic")
        {
            SupportOrdering = false, MaxSizeInMegabytes = 3072, MaxMessageSizeInKilobytes = 100, UserMetadata = "metadata",
        }));
        var subscription = BrokerFixture.Require(fixture.Namespace.CreateSubscription(
            new SubscriptionDescription("topic", "sub") { DeadLetteringOnFilterEvaluationExceptions = false }, null));

        await Assert.That(fixture.Namespace.UpdateQueue(new QueueDescription("queue")).Value).IsEqualTo(queue);
        await Assert.That(fixture.Namespace.UpdateTopic(new TopicDescription("topic")).Value).IsEqualTo(topic);
        await Assert.That(fixture.Namespace.UpdateSubscription(new SubscriptionDescription("topic", "sub")).Value).IsEqualTo(subscription);
    }

    [Test]
    public async Task Empty_keys_of_access_rules_are_generated_once()
    {
        var fixture = new BrokerFixture();
        var rule = new AuthorizationRule("rule", "", "mine", ["Send"]);

        var created = BrokerFixture.Require(fixture.Namespace.CreateTopic(new TopicDescription("topic") { AuthorizationRules = [rule] }));
        var updated = BrokerFixture.Require(fixture.Namespace.UpdateTopic(new TopicDescription("topic")
        {
            AuthorizationRules = [rule, rule with { KeyName = "other" }],
        }));

        var key = created.AuthorizationRules![0].PrimaryKey;
        await Assert.That(Convert.FromBase64String(key).Length).IsEqualTo(32);
        await Assert.That(created.AuthorizationRules[0].SecondaryKey).IsEqualTo("mine");
        await Assert.That(updated.AuthorizationRules![0].PrimaryKey).IsEqualTo(key);
        await Assert.That(updated.AuthorizationRules[1].PrimaryKey).IsNotEqualTo(key);
    }

    [Test]
    public async Task Refused_creation_leaves_the_namespace_unchanged()
    {
        var fixture = new BrokerFixture();
        fixture.CreateTopic();
        var before = fixture.Namespace.GetRuntimeInfo("topic");

        BrokerErrorCode[] codes =
        [
            fixture.Namespace.CreateQueue(new QueueDescription("queue") { LockDuration = TimeSpan.FromHours(1) }).Error.Code,
            fixture.Namespace.CreateTopic(new TopicDescription("other") { MaxSizeInMegabytes = 1 }).Error.Code,
            fixture.Namespace.CreateSubscription(new SubscriptionDescription("topic", "sub") { MaxDeliveryCount = 0 }, null).Error.Code,
            fixture.Namespace.CreateSubscription(
                new SubscriptionDescription("topic", "sub"), new RuleDescription("@", new TrueFilter())).Error.Code,
        ];

        await Assert.That(codes.All(code => code is BrokerErrorCode.ArgumentOutOfRange or BrokerErrorCode.InvalidArgument)).IsTrue();
        await Assert.That(fixture.Namespace.ListQueues(0, 10)).IsEmpty();
        await Assert.That(fixture.Namespace.ListTopics(0, 10).Count).IsEqualTo(1);
        await Assert.That(fixture.Namespace.GetRuntimeInfo("topic")).IsEqualTo(before);
        await Assert.That(fixture.Broker.TryGetEntity("topic/Subscriptions/sub", out _)).IsFalse();
    }

    [Test]
    public async Task Window_from_the_configuration_file_can_be_sent_back()
    {
        var fixture = new BrokerFixture();
        var window = TimeSpan.FromSeconds(5);
        BrokerFixture.Require(fixture.Namespace.CreateQueue(new QueueDescription("queue")
        {
            Origin = EntityOrigin.Configuration, DuplicateDetectionHistoryTimeWindow = window,
        }));
        BrokerFixture.Require(fixture.Namespace.CreateTopic(new TopicDescription("topic")
        {
            Origin = EntityOrigin.Configuration, DuplicateDetectionHistoryTimeWindow = window,
        }));

        var queue = fixture.Namespace.UpdateQueue(new QueueDescription("queue") { DuplicateDetectionHistoryTimeWindow = window });
        var topic = fixture.Namespace.UpdateTopic(new TopicDescription("topic") { DuplicateDetectionHistoryTimeWindow = window });
        var changed = fixture.Namespace.UpdateQueue(
            new QueueDescription("queue") { DuplicateDetectionHistoryTimeWindow = TimeSpan.FromSeconds(6) });

        await Assert.That(queue.Value!.DuplicateDetectionHistoryTimeWindow).IsEqualTo(window);
        await Assert.That(topic.Value!.DuplicateDetectionHistoryTimeWindow).IsEqualTo(window);
        await Assert.That(changed.Error.Code).IsEqualTo(BrokerErrorCode.ArgumentOutOfRange);
    }

    [Test]
    public async Task Forwarding_target_must_exist()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue("target");
        fixture.CreateTopic();
        fixture.CreateSubscription();

        BrokerError[] refused =
        [
            fixture.Namespace.CreateQueue(new QueueDescription("queue") { ForwardTo = "missing" }).Error,
            fixture.Namespace.CreateQueue(new QueueDescription("queue") { ForwardDeadLetteredMessagesTo = "missing" }).Error,
            fixture.Namespace.CreateSubscription(new SubscriptionDescription("topic", "new") { ForwardTo = "missing" }, null).Error,
            fixture.Namespace.UpdateQueue(new QueueDescription("target") { ForwardTo = "missing" }).Error,
            fixture.Namespace.UpdateSubscription(new SubscriptionDescription("topic", "sub") { ForwardTo = "missing" }).Error,
            fixture.Namespace.UpdateSubscription(
                new SubscriptionDescription("topic", "sub") { ForwardDeadLetteredMessagesTo = "missing" }).Error,
        ];

        await Assert.That(refused.Select(error => error.Code).Distinct()).IsEquivalentTo([BrokerErrorCode.ForwardingTargetNotFound]);
        await Assert.That(refused[1].Detail).IsEqualTo(
            "The value supplied must be the name of an existing queue or topic.\r\nParameter name: ForwardDeadLetteredMessagesTo\r\nActual value was missing.");
        await Assert.That(fixture.Namespace.GetQueue("queue")).IsNull();
        await Assert.That(fixture.Namespace.GetQueue("target")!.ForwardTo).IsNull();
        await Assert.That(fixture.Namespace.GetSubscription("topic", "new")).IsNull();
    }

    [Test]
    [Arguments("TARGET")]
    [Arguments("sb://any.host/target")]
    [Arguments("topic")]
    public async Task Forwarding_target_can_be_set_and_removed(string target)
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue("target");
        fixture.CreateTopic();

        var created = fixture.Namespace.CreateQueue(new QueueDescription("queue") { ForwardTo = target });
        var removed = fixture.Namespace.UpdateQueue(new QueueDescription("queue") { ForwardTo = "" });

        await Assert.That(created.Value!.ForwardTo).IsEqualTo(target);
        await Assert.That(removed.Value!.ForwardTo).IsNull();
    }

    // Recorded by test_mgmt_queue_update_dict_success of the Python SDK.
    [Test]
    public async Task Queue_can_be_changed_to_forward_to_itself()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue();

        var updated = fixture.Namespace.UpdateQueue(new QueueDescription("queue") { ForwardTo = "sb://any.host/queue" });

        await Assert.That(updated.IsSuccess).IsTrue();
    }

    [Test]
    public async Task Lists_are_sorted_by_name_and_paged()
    {
        var fixture = new BrokerFixture();
        string[] names = ["b", "C", "a", "D"];
        foreach (var name in names)
        {
            fixture.CreateQueue(name);
            fixture.CreateTopic("t" + name);
        }

        foreach (var name in names)
        {
            fixture.CreateSubscription("ta", name);
        }

        foreach (var name in names)
        {
            BrokerFixture.Require(fixture.Namespace.CreateRule("ta", "a", new RuleDescription("r" + name, new TrueFilter())));
        }

        await Assert.That(Names(fixture.Namespace.ListQueues(0, 10))).IsEquivalentTo(["a", "b", "C", "D"], CollectionOrdering.Matching);
        await Assert.That(Names(fixture.Namespace.ListQueues(1, 2))).IsEquivalentTo(["b", "C"], CollectionOrdering.Matching);
        await Assert.That(Names(fixture.Namespace.ListQueues(4, 2))).IsEmpty();
        await Assert.That(Names(fixture.Namespace.ListTopics(2, 10))).IsEquivalentTo(["tC", "tD"], CollectionOrdering.Matching);
        await Assert.That(Names(fixture.Namespace.ListSubscriptions("ta", 1, 2))).IsEquivalentTo(["b", "C"], CollectionOrdering.Matching);
        await Assert.That(RuleNames(0, 10)).IsEquivalentTo(["$Default", "ra", "rb", "rC", "rD"], CollectionOrdering.Matching);
        await Assert.That(RuleNames(3, 1)).IsEquivalentTo(["rC"], CollectionOrdering.Matching);
        await Assert.That(RuleNames(9, int.MaxValue)).IsEmpty();

        static string[] Names(IEnumerable<EntityDescription> entities) => [.. entities.Select(entity => entity.Name)];

        string[] RuleNames(int skip, int top) => [.. fixture.Namespace.ListRules("ta", "a", skip, top).Select(rule => rule.Name)];
    }

    [Test]
    public async Task Rule_that_does_not_compile_changes_nothing()
    {
        var error = new BrokerError(BrokerErrorCode.InvalidArgument, "Bad syntax.");
        var compiler = new FakeRuleCompiler(rule => rule.Filter is SqlFilter
            ? new BrokerResult<IRuleEvaluator>(error, null)
            : new BrokerResult<IRuleEvaluator>(default, FakeRuleEvaluator.MatchAll()));
        var fixture = new BrokerFixture(compiler);
        var invalid = new RuleDescription("$Default", new SqlFilter("("));
        fixture.CreateTopic();
        var refused = fixture.Namespace.CreateSubscription(new SubscriptionDescription("topic", "sub"), invalid);
        fixture.CreateSubscription();

        await Assert.That(refused.Error).IsEqualTo(error);
        await Assert.That(fixture.Namespace.CreateRule("topic", "sub", invalid with { Name = "new" })).IsEqualTo(error);
        await Assert.That(fixture.Namespace.UpdateRule("topic", "sub", invalid)).IsEqualTo(error);
        await Assert.That(fixture.Namespace.ListRules("topic", "sub", 0, 10).Single().Filter).IsEqualTo(new TrueFilter());
        await Assert.That(compiler.Compiled.Count).IsEqualTo(4);
    }

    [Test]
    public async Task Rule_with_values_that_are_too_large_is_refused_before_it_is_compiled()
    {
        var compiler = FakeRuleCompiler.Returning(FakeRuleEvaluator.MatchAll());
        var fixture = new BrokerFixture(compiler);
        fixture.CreateTopic();
        fixture.CreateSubscription();
        var tooLarge = new RuleDescription("$Default", new CorrelationFilter { Label = new string('x', 64 * 1024) });

        var created = fixture.Namespace.CreateRule("topic", "sub", tooLarge with { Name = "new" });
        var updated = fixture.Namespace.UpdateRule("topic", "sub", tooLarge);
        var subscription = fixture.Namespace.CreateSubscription(new SubscriptionDescription("topic", "other"), tooLarge);

        await Assert.That(new[] { created.Code, updated.Code, subscription.Error.Code }.Distinct())
            .IsEquivalentTo([BrokerErrorCode.ArgumentOutOfRange]);
        await Assert.That(compiler.Compiled.Count).IsEqualTo(1);
        await Assert.That(fixture.Namespace.ListRules("topic", "sub", 0, 10).Single().Filter).IsEqualTo(new TrueFilter());
        await Assert.That(fixture.Namespace.GetSubscription("topic", "other")).IsNull();
    }

    [Test]
    public async Task Lists_follow_every_creation_update_and_deletion()
    {
        var fixture = new BrokerFixture();
        fixture.CreateTopic();
        await AssertLists([], []);

        fixture.CreateQueue("b");
        fixture.CreateSubscription(name: "b");
        await AssertLists(["b"], ["b"]);

        fixture.CreateQueue("a");
        fixture.CreateSubscription(name: "a");
        await AssertLists(["a", "b"], ["a", "b"]);

        BrokerFixture.Require(fixture.Namespace.UpdateQueue(new QueueDescription("a") { UserMetadata = "changed" }));
        await Assert.That(fixture.Namespace.ListQueues(0, 1).Single().UserMetadata).IsEqualTo("changed");

        BrokerFixture.Require(fixture.Namespace.DeleteQueue("a"));
        BrokerFixture.Require(fixture.Namespace.DeleteSubscription("topic", "b"));
        await AssertLists(["b"], ["a"]);

        async Task AssertLists(string[] queues, string[] subscriptions)
        {
            await Assert.That(fixture.Namespace.ListQueues(0, 10).Select(queue => queue.Name))
                .IsEquivalentTo(queues, CollectionOrdering.Matching);
            await Assert.That(fixture.Namespace.ListSubscriptions("topic", 0, 10).Select(subscription => subscription.Name))
                .IsEquivalentTo(subscriptions, CollectionOrdering.Matching);
        }
    }

    // A controlled clock can run timer callbacks when it is read. The lock of the namespace is reentrant, so a callback inside
    // it could change the namespace in the middle of another change.
    [Test]
    public async Task Clock_is_never_read_under_the_namespace_lock()
    {
        var clock = new CallbackClock();
        var broker = new Broker(new BrokerClocks(clock, TimeProvider.System), BrokerFixture.CreateRewriter(),
            new FakeMessagePropertyReaderFactory(), BrokerFixture.CreateRuleCompiler());
        var manager = broker.Namespace;
        BrokerFixture.Require(manager.CreateQueue(new QueueDescription("probe")));
        var reads = 0;
        var blocked = 0;

        // Another thread can only change the namespace when the thread that reads the clock does not hold the lock.
        clock.OnRead = () =>
        {
            reads++;
            var other = new Thread(() => manager.DeleteQueue("missing")) { IsBackground = true };
            other.Start();
            blocked += other.Join(TestWait.Limit) ? 0 : 1;
        };

        BrokerFixture.Require(manager.CreateQueue(new QueueDescription("queue")));
        BrokerFixture.Require(manager.UpdateQueue(new QueueDescription("queue")));
        BrokerFixture.Require(manager.CreateTopic(new TopicDescription("topic")));
        BrokerFixture.Require(manager.UpdateTopic(new TopicDescription("topic")));
        BrokerFixture.Require(manager.CreateSubscription(new SubscriptionDescription("topic", "sub"), null));
        BrokerFixture.Require(manager.UpdateSubscription(new SubscriptionDescription("topic", "sub")));
        BrokerFixture.Require(manager.CreateRule("topic", "sub", new RuleDescription("rule", new TrueFilter())));
        BrokerFixture.Require(manager.UpdateRule("topic", "sub", new RuleDescription("rule", new FalseFilter())));
        BrokerFixture.Require(manager.DeleteRule("topic", "sub", "rule"));
        BrokerFixture.Require(manager.DeleteSubscription("topic", "sub"));
        BrokerFixture.Require(manager.DeleteTopic("topic"));
        BrokerFixture.Require(manager.DeleteQueue("queue"));

        await Assert.That(reads).IsGreaterThanOrEqualTo(8);
        await Assert.That(blocked).IsEqualTo(0);
    }

    [Test]
    public async Task Filter_counts_follow_every_change()
    {
        var fixture = new BrokerFixture();
        var correlation = new RuleDescription("rule", new CorrelationFilter { Label = "a" });
        fixture.CreateTopic();
        fixture.CreateSubscription();
        fixture.CreateSubscription(name: "other", rule: correlation);

        await Assert.That(Count()).IsEqualTo((2, 1, 1));

        BrokerFixture.Require(fixture.Namespace.UpdateRule("topic", "other", correlation with { Filter = new FalseFilter() }));
        await Assert.That(Count()).IsEqualTo((2, 2, 0));

        BrokerFixture.Require(fixture.Namespace.DeleteRule("topic", "sub", "$default"));
        await Assert.That(Count()).IsEqualTo((2, 1, 0));
        await Assert.That(fixture.Namespace.ListRules("topic", "sub", 0, 10)).IsEmpty();

        BrokerFixture.Require(fixture.Namespace.DeleteSubscription("topic", "other"));
        await Assert.That(Count()).IsEqualTo((1, 0, 0));

        (int, int, int) Count()
        {
            var info = fixture.Namespace.GetRuntimeInfo("topic")!.Value;
            return (info.SubscriptionCount, info.SqlFilterCount, info.CorrelationFilterCount);
        }
    }

    [Test]
    public async Task Access_times_start_as_documented_and_follow_the_clock()
    {
        var fixture = new BrokerFixture();
        var start = fixture.Clock.GetUtcNow();
        fixture.CreateQueue();
        fixture.CreateTopic();
        var topicBefore = fixture.Namespace.GetRuntimeInfo("topic")!.Value;
        fixture.CreateSubscription();
        var subscription = fixture.Namespace.GetRuntimeInfo("topic/Subscriptions/sub")!.Value;

        await Assert.That(fixture.Namespace.GetRuntimeInfo("queue")!.Value.AccessedAt).IsEqualTo(DateTimeOffset.MinValue);
        await Assert.That(topicBefore.AccessedAt).IsEqualTo(DateTimeOffset.MinValue);
        await Assert.That((subscription.CreatedAt, subscription.UpdatedAt, subscription.AccessedAt)).IsEqualTo((start, start, start));

        fixture.Clock.Advance(TimeSpan.FromMinutes(1));
        BrokerFixture.Send(fixture.GetEntity());
        await Assert.That(AccessedAt()).IsEqualTo(start.AddMinutes(1));

        fixture.Clock.Advance(TimeSpan.FromMinutes(1));
        BrokerFixture.Receive(fixture.GetEntity(), credit: 1);
        await Assert.That(AccessedAt()).IsEqualTo(start.AddMinutes(2));

        // A request to receive counts without a message, as the .NET SDK documents for QueueRuntimeProperties.AccessedAt.
        fixture.Clock.Advance(TimeSpan.FromMinutes(1));
        BrokerFixture.Receive(fixture.GetEntity(), credit: 1).Consumer.Close();
        await Assert.That(AccessedAt()).IsEqualTo(start.AddMinutes(3));

        // A receiver without credit, a peek and a refused send are no access.
        fixture.Clock.Advance(TimeSpan.FromMinutes(1));
        BrokerFixture.Receive(fixture.GetEntity(), credit: 0);
        BrokerFixture.Peek(fixture.GetEntity());
        fixture.GetEntity().Enqueue(TestMessages.CreateText(), default, new FakeBrokerTransaction(this));
        await Assert.That(AccessedAt()).IsEqualTo(start.AddMinutes(3));

        // For a subscription only receiving counts, not a message that arrives.
        const string SubscriptionPath = "topic/Subscriptions/sub";
        BrokerFixture.Require(BrokerFixture.Send(fixture.GetEntity("topic")));
        await Assert.That(AccessedAt(SubscriptionPath)).IsEqualTo(start);
        await Assert.That(AccessedAt("topic")).IsEqualTo(start.AddMinutes(4));
        BrokerFixture.Receive(fixture.GetEntity(SubscriptionPath), credit: 1);
        await Assert.That(AccessedAt(SubscriptionPath)).IsEqualTo(start.AddMinutes(4));

        DateTimeOffset AccessedAt(string path = "queue") => fixture.Namespace.GetRuntimeInfo(path)!.Value.AccessedAt;
    }

    [Test]
    public async Task Many_accesses_in_one_millisecond_do_not_move_the_time_ahead_of_the_clock()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue();
        for (var i = 0; i < 1000; i++)
        {
            BrokerFixture.Send(fixture.GetEntity());
        }

        await Assert.That(fixture.Namespace.GetRuntimeInfo("queue")!.Value.AccessedAt)
            .IsEqualTo(fixture.Clock.GetUtcNow().AddMilliseconds(1));
    }

    [Test]
    [Arguments(0)]
    [Arguments(1025)]
    public async Task Broker_refuses_a_default_message_size_that_no_entity_can_have(long size)
    {
        var clocks = new BrokerClocks(TimeProvider.System, TimeProvider.System);
        var readers = new FakeMessagePropertyReaderFactory();
        var compiler = BrokerFixture.CreateRuleCompiler();

        await Assert.That(() => new Broker(clocks, BrokerFixture.CreateRewriter(), readers, compiler, size)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(new Broker(clocks, BrokerFixture.CreateRewriter(), readers, compiler, 1024).Namespace.CreateQueue(new QueueDescription("queue"))
            .Value!.MaxMessageSizeInKilobytes).IsEqualTo(1024);
    }

    [Test]
    [Arguments(NamespaceTier.Standard, 256, 1024)]
    [Arguments(NamespaceTier.Premium, 1024, 102_400)]
    public async Task The_tier_decides_the_message_size(NamespaceTier tier, long size, long maximum)
    {
        var broker = CreateBroker();
        var entities = broker.Namespace;

        await Assert.That(entities.CreateQueue(new QueueDescription("queue")).Value!.MaxMessageSizeInKilobytes).IsEqualTo(size);
        await Assert.That(entities.CreateTopic(new TopicDescription("topic")).Value!.MaxMessageSizeInKilobytes).IsEqualTo(size);
        await Assert.That(entities.UpdateQueue(new QueueDescription("queue") { MaxMessageSizeInKilobytes = maximum }).IsSuccess).IsTrue();
        await Assert.That(entities.UpdateTopic(new TopicDescription("topic") { MaxMessageSizeInKilobytes = maximum }).IsSuccess).IsTrue();
        await Assert.That(entities.UpdateQueue(new QueueDescription("queue") { MaxMessageSizeInKilobytes = maximum + 1 }).IsSuccess).IsFalse();
        await Assert.That(entities.UpdateTopic(new TopicDescription("topic") { MaxMessageSizeInKilobytes = maximum + 1 }).IsSuccess).IsFalse();
        await Assert.That(broker.TryGetEntity("queue", out var queue)).IsTrue();
        await Assert.That(queue!.GetSendLimit().Value).IsEqualTo(maximum * 1024);
        await Assert.That(() => CreateBroker(maximum + 1)).Throws<ArgumentOutOfRangeException>();

        Broker CreateBroker(long? defaultSize = null) => new(
            new BrokerClocks(TimeProvider.System, TimeProvider.System), BrokerFixture.CreateRewriter(), new FakeMessagePropertyReaderFactory(),
            BrokerFixture.CreateRuleCompiler(), defaultSize, tier: tier);
    }

    private sealed class CallbackClock : TimeProvider
    {
        public Action? OnRead { get; set; }

        public override DateTimeOffset GetUtcNow()
        {
            OnRead?.Invoke();
            return base.GetUtcNow();
        }
    }
}
