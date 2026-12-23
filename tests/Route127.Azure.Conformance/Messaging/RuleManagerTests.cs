// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-js at e280a953df3c08ff06a810cb9d1320421d6604ee
//   sdk/servicebus/service-bus/test/public/ruleManager.spec.ts (add rules, throws if add rule with same name twice)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Globalization;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Conformance.Harness;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>What <see cref="ServiceBusRuleManager"/> does over <c>&lt;subscription&gt;/$management</c>, and which messages then arrive.</summary>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class RuleManagerTests(Route127Session broker)
{
    private const string Subscription = "sub";

    // Long enough for a message that was sent before another one that has arrived.
    private static readonly TimeSpan ShortWait = TimeSpan.FromSeconds(1);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L585-L599
    private static readonly Order[] Orders =
    [
        new("blue", 5, "low"),
        new("red", 10, "high"),
        new("yellow", 5, "low"),
        new("blue", 10, "low"),
        new("blue", 5, "high"),
        new("blue", 10, "low"),
        new("red", 5, "low"),
        new("red", 10, "low"),
        new("red", 5, "low"),
        new("yellow", 10, "high"),
        new("yellow", 5, "low"),
        new("yellow", 10, "low"),
    ];

    // Property values of all the types in the JavaScript test, which are string, number, boolean and date.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L18-L89
    // https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/test/public/ruleManager.spec.ts#L82-L143
    [Test]
    public async Task AddGetAndRemoveRules(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.RuleTopic, ct);
        await using var client = broker.CreateClient();
        await using var manager = client.CreateRuleManager(scope["topic"], Subscription);
        await AssertSameAsync((await GetRulesAsync(manager, ct)).Single(), new CreateRuleOptions(RuleProperties.DefaultRuleName, new TrueRuleFilter()));
        var sql = new CreateRuleOptions("sqlRule", new SqlRuleFilter("price > 10"));
        var correlation = new CreateRuleOptions("correlationRule")
        {
            Filter = new CorrelationRuleFilter
            {
                CorrelationId = "correlationId",
                Subject = "label",
                MessageId = "messageId",
                ApplicationProperties =
                {
                    ["key1"] = "value1",
                    ["key2"] = 2,
                    ["key3"] = true,
                    ["key4"] = new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc),
                },
                ReplyTo = "replyTo",
                ReplyToSessionId = "replyToSessionId",
                SessionId = "sessionId",
                To = "to",
            },
            Action = new SqlRuleAction("Set CorrelationId = 'newValue'"),
        };

        await manager.CreateRuleAsync(sql, ct);
        await manager.CreateRuleAsync(correlation, ct);

        var rules = await GetRulesAsync(manager, ct);
        await Assert.That(rules.Select(rule => rule.Name))
            .IsEquivalentTo([RuleProperties.DefaultRuleName, "correlationRule", "sqlRule"], CollectionOrdering.Matching);
        await AssertSameAsync(rules[1], correlation);
        await AssertSameAsync(rules[2], sql);

        foreach (var rule in rules)
        {
            await manager.DeleteRuleAsync(rule.Name, ct);
        }

        await Assert.That(await GetRulesAsync(manager, ct)).IsEmpty();
    }

    // The text comes from the JavaScript test. The path before the name is unconfirmed, so this does not check it.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L104-L125
    // https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/test/public/ruleManager.spec.ts#L273-L288
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/RuleManager/ServiceBusRuleManager.cs
    [Test]
    public async Task ThrowIfAddSameRuleNameTwice(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.RuleTopic, ct);
        await using var client = broker.CreateClient();
        await using var manager = client.CreateRuleManager(scope["topic"], Subscription);
        var first = new CreateRuleOptions("ruleName", new CorrelationRuleFilter { Subject = "yellow" });
        await manager.CreateRuleAsync(first, ct);

        var exception = await Assert.That(
            async () => await manager.CreateRuleAsync("ruleName", new CorrelationRuleFilter { Subject = "red" }, ct)).Throws<ServiceBusException>();

        await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.MessagingEntityAlreadyExists);
        await Assert.That(exception.Message).Matches("The messaging entity '.*ruleName' already exists.");
        await AssertSameAsync((await GetRulesAsync(manager, ct)).Single(rule => rule.Name == "ruleName"), first);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L130-L151
    [Test]
    public async Task DefaultFilter(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.RuleTopic, ct);
        await using var client = broker.CreateClient();
        await using var manager = client.CreateRuleManager(scope["topic"], Subscription);
        await Assert.That((await GetRulesAsync(manager, ct)).Select(rule => rule.Name)).IsEquivalentTo([RuleProperties.DefaultRuleName]);

        await SendOrdersAsync(client, scope["topic"], ct);

        await AssertReceivedAsync(client, scope["topic"], Orders, ct);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L157-L194
    [Test]
    public Task TrueRuleFilter(CancellationToken ct) => AssertFilteredAsync(new TrueRuleFilter(), _ => true, ct);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L199-L232
    [Test]
    public Task FalseRuleFilter(CancellationToken ct) => AssertFilteredAsync(new FalseRuleFilter(), _ => false, ct);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L235-L269
    [Test]
    public Task CorrelationRuleFilterOnTheMessageProperties(CancellationToken ct) =>
        AssertFilteredAsync(new CorrelationRuleFilter { Subject = "red" }, order => order.Color == "red", ct);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L272-L305
    [Test]
    public Task CorrelationRuleFilterOnTheUserProperties(CancellationToken ct) =>
        AssertFilteredAsync(
            new CorrelationRuleFilter { ApplicationProperties = { ["color"] = "red" } }, order => order.Color == "red", ct);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L308-L346
    [Test]
    public async Task CorrelationRuleFilterWithSqlRuleAction(CancellationToken ct)
    {
        var received = await AssertFilteredAsync(
            new CorrelationRuleFilter { ApplicationProperties = { ["Color"] = "blue" } }, order => order.Color == "blue", ct,
            new SqlRuleAction("Set Priority = 'high'"));

        await Assert.That(received.All(message => message.ApplicationProperties["priority"] is "high")).IsTrue();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L349-L383
    [Test]
    public Task SqlRuleFilterOnTheMessageProperties(CancellationToken ct) =>
        AssertFilteredAsync(new SqlRuleFilter("sys.Label = 'yellow'"), order => order.Color == "yellow", ct);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L386-L419
    [Test]
    public Task SqlRuleFilterOnTheUserProperties(CancellationToken ct) =>
        AssertFilteredAsync(new SqlRuleFilter("Color = 'yellow'"), order => order.Color == "yellow", ct);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L422-L460
    [Test]
    public async Task SqlRuleFilterWithAction(CancellationToken ct)
    {
        var received = await AssertFilteredAsync(
            new SqlRuleFilter("Color = 'blue'"), order => order.Color == "blue", ct, new SqlRuleAction("SET Priority = 'high'"));

        await Assert.That(received.All(message => message.ApplicationProperties["priority"] is "high")).IsTrue();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L463-L496
    [Test]
    public Task SqlRuleFilterUsingANDOperator(CancellationToken ct) =>
        AssertFilteredAsync(
            new SqlRuleFilter("Color = 'blue' and Quantity = 10"), order => order.Color == "blue" && order.Quantity == 10, ct);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L499-L532
    [Test]
    public Task SqlRuleFilterUsingOROperator(CancellationToken ct) =>
        AssertFilteredAsync(
            new SqlRuleFilter("Color = 'blue' or Quantity = 10"), order => order.Color == "blue" || order.Quantity == 10, ct);

    // The client asks for 100 rules at a time. All the rules match, and the subscription still gets one copy of each message.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs#L534-L583
    [Test]
    [Arguments(100)]
    [Arguments(150)]
    [Arguments(200)]
    [Arguments(201)]
    public async Task ManyRulesOnSubscription(int count, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.RuleTopic, ct);
        await using var client = broker.CreateClient();
        await using var manager = client.CreateRuleManager(scope["topic"], Subscription);
        await manager.DeleteRuleAsync(RuleProperties.DefaultRuleName, ct);
        var names = Enumerable.Range(0, count).Select(number => $"CorrelationUserPropertyRule-{number}").ToArray();
        foreach (var name in names)
        {
            await manager.CreateRuleAsync(name, new CorrelationRuleFilter { ApplicationProperties = { ["color"] = "red" } }, ct);
        }

        var rules = await GetRulesAsync(manager, ct);

        await Assert.That(rules.Select(rule => rule.Name))
            .IsEquivalentTo(names.Order(StringComparer.OrdinalIgnoreCase), CollectionOrdering.Matching);
        await SendOrdersAsync(client, scope["topic"], ct);
        await AssertReceivedAsync(client, scope["topic"], Orders.Where(order => order.Color == "red"), ct);
    }

    // No source shows what Azure returns for the types that are not in the JavaScript test. A TimeSpan is not here, because the
    // encoder of the SDK refuses it in a rule.
    [Test]
    [Category("Unconfirmed")]
    public async Task Property_values_keep_their_type_or_get_a_wider_one(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.RuleTopic, ct);
        await using var client = broker.CreateClient();
        await using var manager = client.CreateRuleManager(scope["topic"], Subscription);
        var id = Guid.NewGuid();
        (string Key, object Added, object Listed)[] values =
        [
            ("long", 3_000_000_000L, 3_000_000_000L),
            ("double", 1.5, 1.5),
            ("guid", id, id),
            ("byte", (byte)1, 1),
            ("short", (short)-2, -2),
            ("uint", 3_000_000_000U, 3_000_000_000L),
            ("float", 1.5F, 1.5),
        ];
        var filter = new CorrelationRuleFilter();
        foreach (var (key, added, _) in values)
        {
            filter.ApplicationProperties[key] = added;
        }

        await manager.CreateRuleAsync("types", filter, ct);

        var listed = (CorrelationRuleFilter)(await GetRulesAsync(manager, ct)).Single(rule => rule.Name == "types").Filter;
        await Assert.That(DescribeProperties(listed.ApplicationProperties.Select(property => (property.Key, property.Value))))
            .IsEquivalentTo(DescribeProperties(values.Select(value => (value.Key, value.Listed))), CollectionOrdering.Matching);
    }

    // Subscribers get the messages that match at the time of the send:
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/topic-filters
    [Test]
    public async Task Message_that_is_sent_after_a_reply_is_filtered_by_the_new_rules(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.RuleTopic, ct);
        await using var client = broker.CreateClient();
        await using var manager = client.CreateRuleManager(scope["topic"], Subscription);
        await using var sender = client.CreateSender(scope["topic"]);
        await manager.DeleteRuleAsync(RuleProperties.DefaultRuleName, ct);
        var expected = new List<string>();
        for (var i = 0; i < 20; i++)
        {
            await sender.SendMessageAsync(new ServiceBusMessage($"without {i}"), ct);
            await manager.CreateRuleAsync("all", new TrueRuleFilter(), ct);
            await sender.SendMessageAsync(new ServiceBusMessage($"with {i}"), ct);
            expected.Add($"with {i}");
            await manager.DeleteRuleAsync("all", ct);
        }

        // One more than expected, so that a message that should not be there can arrive.
        await using var receiver = client.CreateReceiver(
            scope["topic"], Subscription, new ServiceBusReceiverOptions { PrefetchCount = expected.Count + 1 });
        var received = await receiver.ReceiveManyAsync(expected.Count, ct);

        await Assert.That(received.Select(message => message.Body.ToString())).IsEquivalentTo(expected, CollectionOrdering.Matching);
        await Assert.That(await receiver.ReceiveMessageAsync(ShortWait, ct)).IsNull();
    }

    // No source has the condition or the text for this operation.
    [Test]
    [Category("Unconfirmed")]
    [Arguments("color = ", null, "Invalid filter expression at position 8: expected a value")]
    [Arguments("color = 'red'", "SET color", "Invalid action expression at position 9: expected '='")]
    public async Task Invalid_expression_fails_with_its_position_and_reason_and_adds_nothing(
        string filter, string? action, string text, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.RuleTopic, ct);
        await using var client = broker.CreateClient();
        await using var manager = client.CreateRuleManager(scope["topic"], Subscription);
        var rule = new CreateRuleOptions("broken", new SqlRuleFilter(filter))
        {
            Action = action is null ? null : new SqlRuleAction(action),
        };

        var exception = await Assert.That(async () => await manager.CreateRuleAsync(rule, ct)).Throws<ArgumentException>();

        await Assert.That(exception!.Message).Contains(text);
        await Assert.That((await GetRulesAsync(manager, ct)).Select(listed => listed.Name)).IsEquivalentTo([RuleProperties.DefaultRuleName]);
    }

    // The documentation of the method names the reason, but no test shows that the service gives it for a rule:
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/RuleManager/ServiceBusRuleManager.cs
    [Test]
    [Category("Unconfirmed")]
    public async Task Missing_rule_cannot_be_removed(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.RuleTopic, ct);
        await using var client = broker.CreateClient();
        await using var manager = client.CreateRuleManager(scope["topic"], Subscription);

        var exception = await Assert.That(async () => await manager.DeleteRuleAsync("missing", ct)).Throws<ServiceBusException>();

        await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.MessagingEntityNotFound);
        await Assert.That((await GetRulesAsync(manager, ct)).Count).IsEqualTo(1);
    }

    /// <summary>Replaces the default rule, as each upstream test does, and checks which orders then arrive.</summary>
    private async Task<IReadOnlyList<ServiceBusReceivedMessage>> AssertFilteredAsync(
        RuleFilter filter, Func<Order, bool> matches, CancellationToken ct, RuleAction? action = null)
    {
        await using var scope = await broker.CreateAsync(Topologies.RuleTopic, ct);
        await using var client = broker.CreateClient();
        await using var manager = client.CreateRuleManager(scope["topic"], Subscription);
        await manager.DeleteRuleAsync(RuleProperties.DefaultRuleName, ct);
        await Assert.That(await GetRulesAsync(manager, ct)).IsEmpty();
        await manager.CreateRuleAsync(new CreateRuleOptions("rule", filter) { Action = action }, ct);
        await Assert.That((await GetRulesAsync(manager, ct)).Select(rule => rule.Name)).IsEquivalentTo(["rule"]);

        await SendOrdersAsync(client, scope["topic"], ct);

        return await AssertReceivedAsync(client, scope["topic"], Orders.Where(matches), ct);
    }

    private static async Task SendOrdersAsync(ServiceBusClient client, string topic, CancellationToken ct)
    {
        await using var sender = client.CreateSender(topic);
        foreach (var order in Orders)
        {
            var message = new ServiceBusMessage(order.ToString())
            {
                CorrelationId = order.Priority,
                Subject = order.Color,
                ApplicationProperties = { ["color"] = order.Color, ["quantity"] = order.Quantity, ["priority"] = order.Priority },
            };
            await sender.SendMessageAsync(message, ct);
        }
    }

    /// <summary>Checks that exactly these orders arrive, once each and in the order of the sends. The originals compare only the colors.</summary>
    private static async Task<IReadOnlyList<ServiceBusReceivedMessage>> AssertReceivedAsync(
        ServiceBusClient client, string topic, IEnumerable<Order> expected, CancellationToken ct)
    {
        var bodies = expected.Select(order => order.ToString()).ToArray();
        // One more than expected, so that a message that should not be there can arrive.
        await using var receiver = client.CreateReceiver(
            topic, Subscription, new ServiceBusReceiverOptions { PrefetchCount = bodies.Length + 1 });
        var received = await receiver.ReceiveManyAsync(bodies.Length, ct);

        await Assert.That(received.Select(message => message.Body.ToString())).IsEquivalentTo(bodies, CollectionOrdering.Matching);
        await Assert.That(await receiver.ReceiveMessageAsync(ShortWait, ct)).IsNull();
        return received;
    }

    private static async Task<List<RuleProperties>> GetRulesAsync(ServiceBusRuleManager manager, CancellationToken ct)
    {
        var rules = new List<RuleProperties>();
        await foreach (var rule in manager.GetRulesAsync(ct))
        {
            rules.Add(rule);
        }

        return rules;
    }

    // Equals of the SDK ignores case, the kind of a SQL filter, and an action that only one of the two rules has.
    private static async Task AssertSameAsync(RuleProperties listed, CreateRuleOptions added) =>
        await Assert.That(Describe(listed.Name, listed.Filter, listed.Action)).IsEqualTo(Describe(added.Name, added.Filter, added.Action));

    private static string Describe(string name, RuleFilter filter, RuleAction? action)
    {
        var conditions = filter switch
        {
            SqlRuleFilter sql => sql.SqlExpression,
            CorrelationRuleFilter correlation => string.Join(
                ", ",
                [
                    correlation.CorrelationId, correlation.MessageId, correlation.To, correlation.ReplyTo, correlation.Subject,
                    correlation.SessionId, correlation.ReplyToSessionId, correlation.ContentType ?? "no content type",
                    .. DescribeProperties(correlation.ApplicationProperties.Select(property => (property.Key, property.Value))),
                ]),
            _ => throw new ArgumentException($"Unknown filter {filter.GetType()}.", nameof(filter)),
        };
        return $"{name}: {filter.GetType().Name}({conditions}), action: {(action as SqlRuleAction)?.SqlExpression ?? "none"}";
    }

    private static IEnumerable<string> DescribeProperties(IEnumerable<(string Key, object Value)> properties) =>
        properties
            .OrderBy(property => property.Key, StringComparer.Ordinal)
            .Select(property => string.Create(
                CultureInfo.InvariantCulture,
                $"{property.Key} = {property.Value.GetType().Name} {(property.Value is DateTime time ? time.ToString("O", CultureInfo.InvariantCulture) : property.Value)}"));

    private sealed record Order(string Color, int Quantity, string Priority);
}
