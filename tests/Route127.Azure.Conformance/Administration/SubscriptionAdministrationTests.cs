// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs
//   (BasicSubscriptionCrudOperations, BasicRuleCrudOperations, GetTopicFilterCounts, SqlFilterParams,
//   CorrelationFilterProperties)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/admin/admin_client_test.go (TestAdminClient_NotFound)
//   sdk/messaging/azservicebus/admin/admin_client_topic_filtercount_live_test.go (TestAdminClient_TopicFilterCounts_Live)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-java at 42eb155efac0f9c8d36eedc7357862382b5fb71d
//   sdk/servicebus/azure-messaging-servicebus/src/test/java/com/azure/messaging/servicebus/administration/ServiceBusAdministrationAsyncClientIntegrationTest.java
//   (updateSubscriptionWithRule)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Conformance.Harness;
using Route127.Azure.Conformance.Messaging;
using static Route127.Azure.Conformance.Administration.AdministrationExtensions;

namespace Route127.Azure.Conformance.Administration;

/// <summary>Subscriptions and rules through <see cref="ServiceBusAdministrationClient"/>.</summary>
/// <remarks>These tests list only what is below their own topic, so they can share a broker.</remarks>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class SubscriptionAdministrationTests(Route127Session broker)
{
    private const string Subscription = "sub";

    private static readonly Topology EmptyTopic = new("empty-topic") { Topics = [new("topic")] };

    private static readonly Topology OneSubscription = new("one-subscription")
    {
        Topics = [new("topic") { Subscriptions = [new(Subscription)] }],
    };

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L342
    [Test]
    public async Task BasicSubscriptionCrudOperations(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(EmptyTopic, ct);
        var (client, topic) = (broker.CreateAdministrationClient(), scope["topic"]);
        var options = new CreateSubscriptionOptions(topic, Subscription)
        {
            AutoDeleteOnIdle = TimeSpan.FromHours(1),
            DefaultMessageTimeToLive = TimeSpan.FromDays(2),
            DeadLetteringOnMessageExpiration = true,
            EnableBatchedOperations = false,
            ForwardDeadLetteredMessagesTo = null,
            ForwardTo = null,
            LockDuration = TimeSpan.FromSeconds(45),
            MaxDeliveryCount = 8,
            RequiresSession = true,
            UserMetadata = nameof(BasicSubscriptionCrudOperations),
        };

        SubscriptionProperties created = await client.CreateSubscriptionAsync(options, ct);
        await Assert.That(new CreateSubscriptionOptions(created)).IsEqualTo(options);

        SubscriptionProperties read = await client.GetSubscriptionAsync(topic, Subscription, ct);
        await Assert.That(new CreateSubscriptionOptions(read)).IsEqualTo(options);

        read.DefaultMessageTimeToLive = TimeSpan.FromDays(3);
        read.MaxDeliveryCount = 9;
        SubscriptionProperties updated = await client.UpdateSubscriptionAsync(read, ct);
        await Assert.That(updated).IsEqualTo(read);
        // The original does not read it again.
        await Assert.That((await client.GetSubscriptionAsync(topic, Subscription, ct)).Value).IsEqualTo(read);

        await Assert.That((await client.SubscriptionExistsAsync(topic, Subscription, ct)).Value).IsTrue();
        var listed = await client.GetSubscriptionsAsync(topic, ct).ToListAsync(ct);
        await Assert.That(listed.Select(subscription => (subscription.TopicName, subscription.SubscriptionName)))
            .IsEquivalentTo([(topic, Subscription)]);

        await client.DeleteSubscriptionAsync(topic, Subscription, ct);
        await AssertNotFoundAsync(client.GetSubscriptionAsync(topic, Subscription, ct));

        await client.DeleteTopicAsync(topic, ct);
        await Assert.That((await client.SubscriptionExistsAsync(topic, Subscription, ct)).Value).IsFalse();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L414
    [Test]
    public async Task BasicRuleCrudOperations(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(EmptyTopic, ct);
        var (client, topic) = (broker.CreateAdministrationClient(), scope["topic"]);
        var rule1 = new CreateRuleOptions("rule1", new TrueRuleFilter());
        await client.CreateSubscriptionAsync(new CreateSubscriptionOptions(topic, Subscription), rule1, ct);
        await AssertSameAsync(await client.GetRuleAsync(topic, Subscription, "rule1", ct), rule1);

        var rule2 = new CreateRuleOptions
        {
            Name = "rule2",
            Filter = new SqlRuleFilter("stringValue = @stringParam AND intValue = @intParam AND longValue = @longParam AND dateValue = @dateParam AND timeSpanValue = @timeSpanParam")
            {
                Parameters =
                {
                    { "@stringParam", "string" },
                    { "@intParam", 1 },
                    { "@longParam", 12L },
                    { "@dateParam", DateTime.UtcNow },
                    { "@timeSpanParam", TimeSpan.FromDays(1) },
                },
            },
            Action = new SqlRuleAction("SET a='b'"),
        };
        await client.CreateRuleAsync(topic, Subscription, rule2, ct);
        await AssertSameAsync(await client.GetRuleAsync(topic, Subscription, "rule2", ct), rule2);

        var rule3 = new CreateRuleOptions
        {
            Name = "rule3",
            Filter = new CorrelationRuleFilter
            {
                ContentType = "contentType",
                CorrelationId = "correlationId",
                Subject = "label",
                MessageId = "messageId",
                ReplyTo = "replyTo",
                ReplyToSessionId = "replyToSessionId",
                SessionId = "sessionId",
                To = "to",
                ApplicationProperties = { { "customKey", "customValue" } },
            },
            Action = null,
        };
        await client.CreateRuleAsync(topic, Subscription, rule3, ct);
        RuleProperties read = await client.GetRuleAsync(topic, Subscription, "rule3", ct);
        await AssertSameAsync(read, rule3);

        var rules = await client.GetRulesAsync(topic, Subscription, ct).ToListAsync(ct);
        await Assert.That(rules.Count).IsEqualTo(3);
        await AssertSameAsync(rules[0], rule1);
        await AssertSameAsync(rules[1], rule2);
        await AssertSameAsync(rules[2], rule3);

        ((CorrelationRuleFilter)read.Filter).CorrelationId = "correlationIdModified";
        RuleProperties updated = await client.UpdateRuleAsync(topic, Subscription, read, ct);
        await AssertSameAsync(updated, new CreateRuleOptions(read));
        // The original does not read it again.
        await AssertSameAsync(await client.GetRuleAsync(topic, Subscription, "rule3", ct), new CreateRuleOptions(read));

        await Assert.That((await client.RuleExistsAsync(topic, Subscription, "rule1", ct)).Value).IsTrue();
        await client.DeleteRuleAsync(topic, Subscription, "rule1", ct);
        await AssertNotFoundAsync(client.GetRuleAsync(topic, Subscription, "rule1", ct));
        await Assert.That((await client.RuleExistsAsync(topic, Subscription, "rule1", ct)).Value).IsFalse();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L900
    [Test]
    public async Task SqlFilterParams(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(OneSubscription, ct);
        var client = broker.CreateAdministrationClient();
        var options = new CreateRuleOptions("rule1", new SqlRuleFilter(
            "PROPERTY(@propertyName) = @stringPropertyValue " +
            "AND PROPERTY(intProperty) = @intPropertyValue " +
            "AND PROPERTY(longProperty) = @longPropertyValue " +
            "AND PROPERTY(boolProperty) = @boolPropertyValue " +
            "AND PROPERTY(doubleProperty) = @doublePropertyValue ")
        {
            Parameters =
            {
                { "@propertyName", "MyProperty" },
                { "@stringPropertyValue", "string" },
                { "@intPropertyValue", 3 },
                { "@longPropertyValue", 3L },
                { "@boolPropertyValue", true },
                { "@doublePropertyValue", 3.0 },
            },
        });

        await AssertSameAsync(await client.CreateRuleAsync(scope["topic"], Subscription, options, ct), options);
        // The original does not read it again.
        await AssertSameAsync(await client.GetRuleAsync(scope["topic"], Subscription, "rule1", ct), options);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L937
    // The original has the first three values. The others are the rest of the types that the SDK can send:
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Administration/Rules/XmlObjectConvertor.cs
    [Test]
    public async Task CorrelationFilterProperties(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(OneSubscription, ct);
        var client = broker.CreateAdministrationClient();
        var options = new CreateRuleOptions("rule1", new CorrelationRuleFilter
        {
            ApplicationProperties =
            {
                { "stringKey", "stringVal" },
                { "intKey", 5 },
                { "dateTimeKey", DateTime.UtcNow },
                { "longKey", 5L },
                { "boolKey", false },
                { "doubleKey", 0.1 },
                { "timeSpanKey", TimeSpan.FromMilliseconds(1.5) },
            },
        });

        await AssertSameAsync(await client.CreateRuleAsync(scope["topic"], Subscription, options, ct), options);
        // The original does not read it again.
        await AssertSameAsync(await client.GetRuleAsync(scope["topic"], Subscription, "rule1", ct), options);
    }

    // The older versions of the API do not have the counts, and the SDK then returns 0.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L699
    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/admin/admin_client_topic_filtercount_live_test.go#L22
    [Test]
    [Arguments(ServiceBusAdministrationClientOptions.ServiceVersion.V2024_05, true)]
    [Arguments(ServiceBusAdministrationClientOptions.ServiceVersion.V2021_05, false)]
    [Arguments(ServiceBusAdministrationClientOptions.ServiceVersion.V2017_04, false)]
    public async Task GetTopicFilterCounts(
        ServiceBusAdministrationClientOptions.ServiceVersion version, bool hasCounts, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(OneSubscription, ct);
        var (client, topic) = (broker.CreateAdministrationClient(version), scope["topic"]);
        TopicRuntimeProperties before = await client.GetTopicRuntimePropertiesAsync(topic, ct);
        await Assert.That((before.SqlFilterCount, before.CorrelationFilterCount)).IsEqualTo(hasCounts ? (1, 0) : (0, 0));

        await client.CreateRuleAsync(topic, Subscription, new CreateRuleOptions("sqlRule", new SqlRuleFilter("1=1")), ct);
        await client.CreateRuleAsync(
            topic, Subscription, new CreateRuleOptions("correlationRule", new CorrelationRuleFilter { CorrelationId = "abc" }), ct);

        TopicRuntimeProperties after = await client.GetTopicRuntimePropertiesAsync(topic, ct);
        await Assert.That((after.SqlFilterCount, after.CorrelationFilterCount)).IsEqualTo(hasCounts ? (2, 1) : (0, 0));
    }

    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/admin/admin_client_test.go#L1154
    [Test]
    public async Task Missing_subscription_or_rule_of_an_existing_topic_is_not_found(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(OneSubscription, ct);
        var (client, topic) = (broker.CreateAdministrationClient(), scope["topic"]);

        await AssertNotFoundAsync(client.GetSubscriptionAsync(topic, "missing", ct));
        await AssertNotFoundAsync(client.GetSubscriptionRuntimePropertiesAsync(topic, "missing", ct));
        await AssertNotFoundAsync(client.DeleteSubscriptionAsync(topic, "missing", ct));
        await AssertNotFoundAsync(client.GetRuleAsync(topic, Subscription, "missing", ct));
        await AssertNotFoundAsync(client.DeleteRuleAsync(topic, Subscription, "missing", ct));
        await AssertNotFoundAsync(client.CreateRuleAsync(topic, "missing", new CreateRuleOptions("rule", new TrueRuleFilter()), ct));
        await AssertNotFoundAsync(client.CreateSubscriptionAsync(topic + "-missing", Subscription, ct));
    }

    // The SDK reports status 400 as an ArgumentException:
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Administration/HttpRequestAndResponse.cs#L108-L111
    [Test]
    [Category("Unconfirmed")]
    public async Task Invalid_expression_is_refused_and_adds_nothing(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(OneSubscription, ct);
        var (client, topic) = (broker.CreateAdministrationClient(), scope["topic"]);

        await AssertInvalidAsync(client.CreateRuleAsync(topic, Subscription, new CreateRuleOptions("filter", new SqlRuleFilter("a = = 1")), ct));
        await AssertInvalidAsync(client.CreateRuleAsync(
            topic, Subscription, new CreateRuleOptions("action", new TrueRuleFilter()) { Action = new SqlRuleAction("SET") }, ct));

        var rules = await client.GetRulesAsync(topic, Subscription, ct).ToListAsync(ct);
        await Assert.That(rules.Select(rule => rule.Name)).IsEquivalentTo(["$Default"]);
    }

    // The rule stays when the subscription changes.
    // https://github.com/Azure/azure-sdk-for-java/blob/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/servicebus/azure-messaging-servicebus/src/test/java/com/azure/messaging/servicebus/administration/ServiceBusAdministrationAsyncClientIntegrationTest.java#L1067
    [Test]
    public async Task UpdateSubscriptionWithRule(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(EmptyTopic, ct);
        var (client, topic) = (broker.CreateAdministrationClient(), scope["topic"]);
        var rule = new CreateRuleOptions("rule", new SqlRuleFilter("color='red'")) { Action = new SqlRuleAction("SET MessageId = 'is-red'") };
        await client.CreateSubscriptionAsync(
            new CreateSubscriptionOptions(topic, Subscription)
            {
                MaxDeliveryCount = 7,
                LockDuration = TimeSpan.FromSeconds(45),
                UserMetadata = "some-metadata-for-testing-subscriptions",
            },
            rule,
            ct);

        SubscriptionProperties existing = await client.GetSubscriptionAsync(topic, Subscription, ct);
        existing.UserMetadata = "updated-metadata: 1728929824";
        existing.AutoDeleteOnIdle = TimeSpan.FromDays(6);

        await Assert.That((await client.UpdateSubscriptionAsync(existing, ct)).Value).IsEqualTo(existing);
        await Assert.That((await client.GetSubscriptionAsync(topic, Subscription, ct)).Value).IsEqualTo(existing);
        await AssertSameAsync((await client.GetRulesAsync(topic, Subscription, ct).ToListAsync(ct)).Single(), rule);
    }

    // The SDK asks for 100 at once and goes on while it gets 100:
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Administration/HttpRequestAndResponse.cs#L144-L156
    [Test]
    public async Task Lists_of_several_pages_have_every_subscription_and_rule_once(CancellationToken ct)
    {
        var names = Enumerable.Range(0, 101).Select(number => $"n-{number:D3}").ToArray();
        await using var scope = await broker.CreateAsync(OneSubscription, ct);
        var (client, topic) = (broker.CreateAdministrationClient(), scope["topic"]);
        foreach (var name in names)
        {
            await client.CreateSubscriptionAsync(topic, name, ct);
            await client.CreateRuleAsync(topic, Subscription, new CreateRuleOptions(name, new CorrelationRuleFilter { Subject = name }), ct);
        }

        var subscriptions = await client.GetSubscriptionsAsync(topic, ct).ToListAsync(ct);
        var runtime = await client.GetSubscriptionsRuntimePropertiesAsync(topic, ct).ToListAsync(ct);
        var rules = await client.GetRulesAsync(topic, Subscription, ct).ToListAsync(ct);

        await Assert.That(subscriptions.Select(subscription => subscription.SubscriptionName)).IsEquivalentTo([.. names, Subscription]);
        await Assert.That(runtime.Select(subscription => subscription.SubscriptionName)).IsEquivalentTo([.. names, Subscription]);
        await Assert.That(rules.Select(rule => rule.Name)).IsEquivalentTo([.. names, "$Default"]);
    }

    // In Microsoft's emulator, an updated subscription with a message never works again:
    // https://github.com/Azure/azure-service-bus-emulator-installer/issues/161
    [Test]
    public async Task Messages_can_be_peeked_and_received_after_each_update_of_the_subscription(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(OneSubscription, ct);
        var (admin, topic) = (broker.CreateAdministrationClient(), scope["topic"]);
        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver(topic, Subscription, new ServiceBusReceiverOptions { PrefetchCount = 10 });
        var sent = await client.CreateSender(topic).SendManyAsync(3, ct);
        await MessagingExtensions.AssertSameAsync(await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1, ct), sent);

        Action<SubscriptionProperties>[] updates =
        [
            subscription => subscription.LockDuration = TimeSpan.FromSeconds(30),
            subscription => subscription.MaxDeliveryCount = 2,
            subscription => subscription.Status = EntityStatus.Disabled,
            subscription => subscription.Status = EntityStatus.Active,
        ];
        foreach (var update in updates)
        {
            SubscriptionProperties subscription = await admin.GetSubscriptionAsync(topic, Subscription, ct);
            update(subscription);
            await admin.UpdateSubscriptionAsync(subscription, ct);
            if (subscription.Status == EntityStatus.Active)
            {
                await MessagingExtensions.AssertSameAsync(await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1, ct), sent);
            }
        }

        var before = DateTimeOffset.UtcNow;
        var received = await receiver.ReceiveManyAsync(3, ct);
        await MessagingExtensions.AssertSameAsync(received, sent);
        // The default is one minute.
        await Assert.That(received[0].LockedUntil).IsLessThan(before.AddSeconds(50));

        // The second delivery is now the last one.
        await receiver.AbandonMessageAsync(received[0], cancellationToken: ct);
        await receiver.AbandonMessageAsync(await receiver.ReceiveMessageAsync(cancellationToken: ct), cancellationToken: ct);
        await using var deadLetters = client.CreateReceiver(topic, Subscription, new() { SubQueue = SubQueue.DeadLetter });
        await Assert.That((await deadLetters.ReceiveMessageAsync(cancellationToken: ct)).MessageId).IsEqualTo(sent[0].MessageId);
        await receiver.CompleteMessageAsync(received[1], ct);
        await receiver.CompleteMessageAsync(received[2], ct);
    }

    // Both ways to manage rules are documented for the same rules:
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/topic-filters
    [Test]
    public async Task Changed_rules_apply_to_the_next_message_and_are_listed_over_AMQP(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(OneSubscription, ct);
        var (admin, topic) = (broker.CreateAdministrationClient(), scope["topic"]);
        await using var client = broker.CreateClient();
        await using var sender = client.CreateSender(topic);
        await using var receiver = client.CreateReceiver(topic, Subscription, new() { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete });
        // Without parameters, which the SDK does not read over AMQP:
        // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/Framing/AmqpSqlFilterCodec.cs
        var red = new CreateRuleOptions("color", new SqlRuleFilter("color = 'red'"))
        {
            Action = new SqlRuleAction("SET matched = 'red'"),
        };

        await admin.CreateRuleAsync(topic, Subscription, red, ct);
        await admin.DeleteRuleAsync(topic, Subscription, "$Default", ct);
        await SendAsync("blue", "red");
        await AssertReceivedAsync("red");

        await using var manager = client.CreateRuleManager(topic, Subscription);
        var listed = new List<RuleProperties>();
        await foreach (var rule in manager.GetRulesAsync(ct))
        {
            listed.Add(rule);
        }

        await AssertSameAsync(listed.Single(), red);

        RuleProperties changed = await admin.GetRuleAsync(topic, Subscription, "color", ct);
        changed.Filter = new CorrelationRuleFilter { ApplicationProperties = { ["color"] = "blue" } };
        changed.Action = new SqlRuleAction("SET matched = 'blue'");
        await admin.UpdateRuleAsync(topic, Subscription, changed, ct);
        await SendAsync("red", "blue");
        await AssertReceivedAsync("blue");

        // The color that must not match goes first, so if it does match, it is received instead of the other one.
        Task SendAsync(params string[] colors) => sender.SendMessagesAsync(
            colors.Select(color => new ServiceBusMessage { ApplicationProperties = { ["color"] = color } }), ct);

        async Task AssertReceivedAsync(string color)
        {
            var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);
            await Assert.That((message.ApplicationProperties["color"], message.ApplicationProperties["matched"])).IsEqualTo(((object)color, (object)color));
        }
    }
}
