// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs
//   (BasicQueueCrudOperations, BasicTopicCrudOperations, BasicSubscriptionCrudOperations, BasicRuleCrudOperations,
//   GetQueueRuntimeInfo, GetTopicRuntimeInfo, GetTopicFilterCounts, ThrowsIfEntityDoesNotExist, ThrowsIfEntityAlreadyExists)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/mgmt_tests/test_mgmt_queues.py (test_mgmt_queue_update_invalid)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/admin/admin_client_test.go
//   (TestAdminClient_TopicAndSubscription_WithFalseFilterDefaultSubscriptionRule, ..._WithCustomFilterDefaultSubscriptionRule,
//   ..._WithActionDefaultSubscriptionRule, ..._WithActionAndFilterDefaultSubscriptionRule)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// These run the same operations on the broker instead of over HTTP.

using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

public class SdkNamespaceTests
{
    [Test]
    public async Task Basic_queue_operations()
    {
        var entities = new BrokerFixture().Namespace;
        var request = new QueueDescription("queue")
        {
            AutoDeleteOnIdle = TimeSpan.FromHours(1),
            DefaultMessageTimeToLive = TimeSpan.FromDays(2),
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(1),
            EnableBatchedOperations = false,
            DeadLetteringOnMessageExpiration = true,
            EnablePartitioning = false,
            LockDuration = TimeSpan.FromSeconds(45),
            MaxDeliveryCount = 8,
            MaxSizeInMegabytes = 1024,
            RequiresDuplicateDetection = true,
            RequiresSession = false,
            UserMetadata = "metadata",
            Status = "Disabled",
            AuthorizationRules = [new AuthorizationRule("allClaims", "", "", ["Manage", "Send", "Listen"])],
        };

        var created = BrokerFixture.Require(entities.CreateQueue(request));
        var rule = created.AuthorizationRules!.Single();

        await Assert.That(created).IsEqualTo(request with { MaxMessageSizeInKilobytes = 256, AuthorizationRules = created.AuthorizationRules });
        await Assert.That(rule.KeyName).IsEqualTo("allClaims");
        await Assert.That(rule.Rights).IsEquivalentTo(["Manage", "Send", "Listen"]);
        await Assert.That(entities.GetQueue("queue")).IsEqualTo(created);

        var change = created with
        {
            MaxDeliveryCount = 9,
            EnableBatchedOperations = true,
            AutoDeleteOnIdle = TimeSpan.FromMinutes(6),
            AuthorizationRules = [new AuthorizationRule("noManage", "first", "second", ["Send", "Listen"])],
        };
        var updated = BrokerFixture.Require(entities.UpdateQueue(change));

        await Assert.That(updated).IsEqualTo(change with { AuthorizationRules = updated.AuthorizationRules });
        await Assert.That(updated.AuthorizationRules!.Single().PrimaryKey).IsEqualTo("first");
        await Assert.That(entities.GetQueue("queue")).IsEqualTo(updated);
        await Assert.That(entities.ListQueues(0, 100)).IsEquivalentTo([updated]);

        await Assert.That(entities.DeleteQueue("queue").IsSuccess).IsTrue();
        await Assert.That(entities.GetQueue("queue")).IsNull();
        await Assert.That(entities.ListQueues(0, 100)).IsEmpty();
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Basic_topic_operations(bool supportOrdering)
    {
        var entities = new BrokerFixture().Namespace;
        var request = new TopicDescription("topic")
        {
            AutoDeleteOnIdle = TimeSpan.FromHours(1),
            DefaultMessageTimeToLive = TimeSpan.FromDays(2),
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(1),
            EnableBatchedOperations = true,
            EnablePartitioning = false,
            MaxSizeInMegabytes = 1024,
            RequiresDuplicateDetection = true,
            UserMetadata = "metadata",
            SupportOrdering = supportOrdering,
        };

        var created = BrokerFixture.Require(entities.CreateTopic(request));

        await Assert.That(created).IsEqualTo(request with { MaxMessageSizeInKilobytes = 256, Status = "Active" });
        await Assert.That(entities.GetTopic("topic")).IsEqualTo(created);

        var change = created with
        {
            EnableBatchedOperations = false,
            DefaultMessageTimeToLive = TimeSpan.FromDays(3),
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(2),
        };

        await Assert.That(BrokerFixture.Require(entities.UpdateTopic(change))).IsEqualTo(change);
        await Assert.That(entities.ListTopics(0, 100)).IsEquivalentTo([change]);

        await Assert.That(entities.DeleteTopic("topic").IsSuccess).IsTrue();
        await Assert.That(entities.GetTopic("topic")).IsNull();
    }

    [Test]
    public async Task Basic_subscription_operations()
    {
        var fixture = new BrokerFixture();
        var entities = fixture.Namespace;
        fixture.CreateTopic();
        var request = new SubscriptionDescription("topic", "sub")
        {
            AutoDeleteOnIdle = TimeSpan.FromHours(1),
            DefaultMessageTimeToLive = TimeSpan.FromDays(2),
            DeadLetteringOnMessageExpiration = true,
            EnableBatchedOperations = false,
            LockDuration = TimeSpan.FromSeconds(45),
            MaxDeliveryCount = 8,
            RequiresSession = true,
            UserMetadata = "metadata",
        };

        var created = BrokerFixture.Require(entities.CreateSubscription(request, defaultRule: null));

        await Assert.That(created).IsEqualTo(request with { Status = "Active", DeadLetteringOnFilterEvaluationExceptions = true });
        await Assert.That(entities.GetSubscription("topic", "sub")).IsEqualTo(created);

        var change = created with { DefaultMessageTimeToLive = TimeSpan.FromDays(3), MaxDeliveryCount = 9 };

        await Assert.That(BrokerFixture.Require(entities.UpdateSubscription(change))).IsEqualTo(change);
        await Assert.That(entities.ListSubscriptions("topic", 0, 100)).IsEquivalentTo([change]);

        await Assert.That(entities.DeleteSubscription("topic", "sub").IsSuccess).IsTrue();
        await Assert.That(entities.GetSubscription("topic", "sub")).IsNull();
        await Assert.That(entities.DeleteTopic("topic").IsSuccess).IsTrue();
    }

    [Test]
    public async Task Basic_rule_operations()
    {
        var fixture = new BrokerFixture();
        var entities = fixture.Namespace;
        var first = new RuleDescription("rule1", new TrueFilter());
        var sql = new RuleDescription(
            "rule2",
            new SqlFilter("intValue = @intParam", new Dictionary<string, PropertyValue> { ["@intParam"] = PropertyValue.FromInt32(1) }),
            new RuleAction("SET a='b'"));
        var correlation = new RuleDescription("rule3", new CorrelationFilter { ContentType = "contentType", Label = "label" });
        var createdAt = fixture.Clock.GetUtcNow();
        fixture.CreateTopic();
        fixture.CreateSubscription(rule: first);

        BrokerFixture.Require(entities.CreateRule("topic", "sub", correlation));
        BrokerFixture.Require(entities.CreateRule("topic", "sub", sql));

        await Assert.That(entities.GetRule("topic", "sub", "rule2")).IsEqualTo(sql with { CreatedAt = createdAt });
        await Assert.That(entities.ListRules("topic", "sub", 0, 100).Select(rule => rule.Name).ToArray()).IsEquivalentTo(["rule1", "rule2", "rule3"], CollectionOrdering.Matching);

        fixture.Clock.Advance(TimeSpan.FromHours(1));
        var change = correlation with { Filter = new CorrelationFilter { CorrelationId = "correlationId" } };
        BrokerFixture.Require(entities.UpdateRule("topic", "sub", change));

        await Assert.That(entities.GetRule("topic", "sub", "rule3")).IsEqualTo(change with { CreatedAt = createdAt });

        BrokerFixture.Require(entities.DeleteRule("topic", "sub", "rule1"));

        await Assert.That(entities.GetRule("topic", "sub", "rule1")).IsNull();
        await Assert.That(entities.ListRules("topic", "sub", 0, 100).Count).IsEqualTo(2);
    }

    [Test]
    public async Task Queue_runtime_information_has_ascending_times_and_counts()
    {
        var fixture = new BrokerFixture();
        var queue = fixture.CreateQueue();
        BrokerFixture.Require(fixture.Namespace.UpdateQueue(queue with { AutoDeleteOnIdle = TimeSpan.FromMinutes(100) }));
        var entity = fixture.GetEntity();
        BrokerFixture.Send(entity);
        BrokerFixture.Send(entity);
        BrokerFixture.Send(entity);
        BrokerFixture.Require(entity.Enqueue(
            TestMessages.CreateText("body"), new SendOptions { ScheduledEnqueueTime = fixture.Clock.GetUtcNow().AddDays(1) }).Error);
        var (sink, _) = BrokerFixture.Receive(entity, credit: 1, ReceiveMode.PeekLock);
        BrokerFixture.Require(entity.Settle(sink.Deliveries.Single().LockToken, new Settlement(SettlementKind.DeadLetter)));

        var info = fixture.Namespace.GetRuntimeInfo("queue")!.Value;

        await Assert.That(info.CreatedAt).IsLessThan(info.UpdatedAt);
        await Assert.That(info.UpdatedAt).IsLessThan(info.AccessedAt);
        await Assert.That(info.ActiveMessageCount).IsEqualTo(2);
        await Assert.That(info.DeadLetterMessageCount).IsEqualTo(1);
        await Assert.That(info.ScheduledMessageCount).IsEqualTo(1);
        await Assert.That(info.SizeInBytes).IsEqualTo(16);
        await Assert.That(fixture.Namespace.GetRuntimeInfo("queue")).IsEqualTo(info);
    }

    [Test]
    public async Task Topic_runtime_information_has_ascending_times_and_counts()
    {
        var fixture = new BrokerFixture();
        var topic = fixture.CreateTopic();
        BrokerFixture.Require(fixture.Namespace.UpdateTopic(topic with { AutoDeleteOnIdle = TimeSpan.FromMinutes(100) }));
        fixture.CreateSubscription();

        var info = fixture.Namespace.GetRuntimeInfo("topic")!.Value;

        await Assert.That(info.CreatedAt).IsLessThan(info.UpdatedAt);
        await Assert.That(info.UpdatedAt).IsLessThan(info.AccessedAt);
        await Assert.That(info.SubscriptionCount).IsEqualTo(1);
    }

    [Test]
    public async Task Topic_counts_the_filters_of_its_subscriptions()
    {
        var fixture = new BrokerFixture();
        fixture.CreateTopic();
        fixture.CreateSubscription();
        BrokerFixture.Require(fixture.Namespace.CreateRule("topic", "sub", new RuleDescription("sqlRule", new SqlFilter("1=1"))));
        BrokerFixture.Require(fixture.Namespace.CreateRule(
            "topic", "sub", new RuleDescription("correlationRule", new CorrelationFilter { CorrelationId = "abc" })));

        var info = fixture.Namespace.GetRuntimeInfo("topic")!.Value;

        await Assert.That(info.SqlFilterCount).IsEqualTo(2);
        await Assert.That(info.CorrelationFilterCount).IsEqualTo(1);
    }

    [Test]
    public async Task Missing_entities_are_not_found()
    {
        var fixture = new BrokerFixture();
        var entities = fixture.Namespace;
        fixture.CreateQueue();
        fixture.CreateTopic();

        BrokerError[] errors =
        [
            entities.UpdateQueue(new QueueDescription("missing")).Error,
            entities.UpdateTopic(new TopicDescription("missing")).Error,
            entities.UpdateSubscription(new SubscriptionDescription("missing", "sub")).Error,
            entities.UpdateSubscription(new SubscriptionDescription("topic", "missing")).Error,
            entities.CreateSubscription(new SubscriptionDescription("missing", "sub"), null).Error,
            entities.CreateSubscription(new SubscriptionDescription("queue", "sub"), null).Error,
            entities.CreateRule("topic", "missing", new RuleDescription("rule", new TrueFilter())),
            entities.UpdateRule("topic", "missing", new RuleDescription("rule", new TrueFilter())),
            entities.DeleteRule("topic", "missing", "rule"),
            entities.DeleteQueue("missing"),
            entities.DeleteTopic("missing"),
            entities.DeleteSubscription("missing", "sub"),
            entities.DeleteQueue("topic"),
            entities.DeleteTopic("queue"),
        ];

        await Assert.That(errors.Select(error => error.Code).Distinct()).IsEquivalentTo([BrokerErrorCode.EntityNotFound]);
        await Assert.That(errors.All(error => error.Detail!.StartsWith("The messaging entity '", StringComparison.Ordinal)
            && error.Detail.EndsWith("' could not be found.", StringComparison.Ordinal))).IsTrue();
        await Assert.That(entities.GetQueue("topic")).IsNull();
        await Assert.That(entities.GetTopic("queue")).IsNull();
        await Assert.That(entities.GetSubscription("missing", "sub")).IsNull();
        await Assert.That(entities.ListSubscriptions("missing", 0, 10)).IsEmpty();
        await Assert.That(entities.ListRules("topic", "missing", 0, 10)).IsEmpty();
        await Assert.That(entities.GetRuntimeInfo("missing")).IsNull();
    }

    [Test]
    public async Task Existing_entities_cannot_be_created_again()
    {
        var fixture = new BrokerFixture();
        var entities = fixture.Namespace;
        fixture.CreateQueue("Queue");
        fixture.CreateTopic("Topic");
        fixture.CreateSubscription("topic", "Sub");

        BrokerErrorCode[] codes =
        [
            entities.CreateQueue(new QueueDescription("queue")).Error.Code,
            entities.CreateQueue(new QueueDescription("topic")).Error.Code,
            entities.CreateTopic(new TopicDescription("topic")).Error.Code,
            entities.CreateTopic(new TopicDescription("queue")).Error.Code,
            entities.CreateSubscription(new SubscriptionDescription("topic", "sub"), null).Error.Code,
            entities.CreateRule("topic", "sub", new RuleDescription("$default", new FalseFilter())).Code,
        ];

        await Assert.That(codes.Distinct()).IsEquivalentTo([BrokerErrorCode.EntityAlreadyExists]);
    }

    [Test]
    public async Task Invalid_queue_updates_are_refused_and_change_nothing()
    {
        var fixture = new BrokerFixture();
        var queue = fixture.CreateQueue();
        var before = fixture.Namespace.GetRuntimeInfo("queue");

        BrokerErrorCode[] codes =
        [
            fixture.Namespace.UpdateQueue(queue with { RequiresSession = true }).Error.Code,
            fixture.Namespace.UpdateQueue(queue with { Name = "iewdm" }).Error.Code,
            fixture.Namespace.UpdateQueue(queue with { Name = "" }).Error.Code,
            fixture.Namespace.UpdateQueue(queue with { LockDuration = TimeSpan.FromDays(25) }).Error.Code,
        ];

        await Assert.That(codes).IsEquivalentTo(
        [
            BrokerErrorCode.InvalidArgument, BrokerErrorCode.EntityNotFound,
            BrokerErrorCode.EntityNotFound, BrokerErrorCode.ArgumentOutOfRange,
        ], CollectionOrdering.Matching);
        await Assert.That(() => fixture.Namespace.UpdateQueue(null!)).Throws<ArgumentNullException>();
        await Assert.That(fixture.Namespace.GetQueue("queue")).IsEqualTo(queue);
        await Assert.That(fixture.Namespace.GetRuntimeInfo("queue")).IsEqualTo(before);
    }

    [Test]
    [MethodDataSource(nameof(FirstRules))]
    public async Task Subscription_starts_with_the_supplied_rule(RuleDescription rule)
    {
        var fixture = new BrokerFixture();
        fixture.CreateTopic();
        fixture.CreateSubscription(rule: rule);

        var stored = fixture.Namespace.ListRules("topic", "sub", 0, 10).Single();

        await Assert.That(stored).IsEqualTo(rule with { CreatedAt = fixture.Clock.GetUtcNow() });
    }

    public static IEnumerable<Func<RuleDescription>> FirstRules()
    {
        var action = new RuleAction(
            "SET MessageID=@stringVar", new Dictionary<string, PropertyValue> { ["@stringVar"] = PropertyValue.FromString("hello world") });
        yield return () => new RuleDescription("$Default", new FalseFilter());
        yield return () => new RuleDescription("TestRule", new SqlFilter("SomeProperty LIKE 'O%'"));
        yield return () => new RuleDescription("$Default", new TrueFilter(), action);
        yield return () => new RuleDescription("$Default", new SqlFilter("SomeProperty LIKE 'O%'"), action);
    }
}
