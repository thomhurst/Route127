// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/RuleManager/RuleManagerLiveTests.cs
//     (SqlRuleFilterOnTheMessageProperties, SqlRuleFilterOnTheUserProperties, SqlRuleFilterUsingANDOperator,
//     SqlRuleFilterUsingOROperator, CorrelationRuleFilterWithSqlRuleAction)
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs (SqlFilterParams)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// Adapted from Azure/azure-sdk-for-js at e280a953df3c08ff06a810cb9d1320421d6604ee
//   sdk/servicebus/service-bus/test/public/ruleManager.spec.ts (list rules)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Route127.Azure.Broker;
using Route127.Testing;

namespace Route127.Azure.Filters.Tests;

public class SdkRuleTests
{
    private static readonly (string Color, int Quantity, string Priority)[] Orders =
    [
        ("blue", 5, "low"),
        ("red", 10, "high"),
        ("yellow", 5, "low"),
        ("blue", 10, "low"),
        ("blue", 5, "high"),
        ("blue", 10, "low"),
        ("red", 5, "low"),
        ("red", 10, "low"),
        ("red", 5, "low"),
        ("yellow", 10, "high"),
        ("yellow", 5, "low"),
        ("yellow", 10, "low"),
    ];

    [Test]
    [Arguments("sys.Label = 'yellow'", "2, 9, 10, 11")]
    [Arguments("Color = 'yellow'", "2, 9, 10, 11")]
    [Arguments("Color = 'blue' and Quantity = 10", "3, 5")]
    [Arguments("Color = 'blue' or Quantity = 10", "0, 1, 3, 4, 5, 7, 9, 11")]
    public async Task Sql_filter_selects_the_same_orders(string expression, string expected)
    {
        await Assert.That(Select(Rules.Compile(expression))).IsEqualTo(expected);
    }

    [Test]
    public async Task Correlation_filter_selects_the_same_orders()
    {
        var rule = Rules.Compile(new CorrelationFilter { Properties = Rules.ToProperties([("Color", "blue")]) });

        await Assert.That(Select(rule)).IsEqualTo("0, 3, 4, 5");
    }

    [Test]
    public async Task Correlation_filter_with_an_action_changes_the_priority()
    {
        var rule = Rules.Compile(
            new CorrelationFilter { Properties = Rules.ToProperties([("Color", "blue")]) }, new RuleAction("Set Priority = 'high'"));

        await Assert.That(Select(rule)).IsEqualTo("0, 3, 4, 5");

        // The orders have the property in lower case, and the rewriter keeps that spelling.
        var changed = Rules.Apply(rule, Rules.Message(("color", "blue"), ("priority", "low")));
        await Assert.That(changed.TryGetUser("priority", out var priority)).IsTrue();
        await Assert.That(priority).IsEqualTo(PropertyValue.FromString("high"));
    }

    [Test]
    public async Task Action_without_a_scope_sets_an_application_property()
    {
        var rule = Rules.Compile(new TrueFilter(), new RuleAction("Set CorrelationId = 'newValue'"));

        await Assert.That(rule.Evaluate(Rules.Message()).Changes!.Single())
            .IsEqualTo(new PropertyChange("CorrelationId", IsSystem: false, IsRemoval: false, PropertyValue.FromString("newValue")));
    }

    [Test]
    public async Task Parameters_of_every_type_can_be_used()
    {
        const string Expression = "PROPERTY(@propertyName) = @stringPropertyValue " +
            "AND PROPERTY(intProperty) = @intPropertyValue " +
            "AND PROPERTY(longProperty) = @longPropertyValue " +
            "AND PROPERTY(boolProperty) = @boolPropertyValue " +
            "AND PROPERTY(doubleProperty) = @doublePropertyValue ";
        var rule = Rules.Compile(
            Expression,
            ("@propertyName", "MyProperty"),
            ("@stringPropertyValue", "string"),
            ("@intPropertyValue", 3),
            ("@longPropertyValue", 3L),
            ("@boolPropertyValue", true),
            ("@doublePropertyValue", 3.0));

        // The argument of PROPERTY is an expression, so these properties hold the names of the properties to compare.
        var message = Rules.Message(
            ("MyProperty", "string"), ("intProperty", "a"), ("longProperty", "b"), ("boolProperty", "c"), ("doubleProperty", "d"),
            ("a", 3), ("b", 3L), ("c", true), ("d", 3.0));

        await Assert.That(rule.Evaluate(message).Outcome).IsEqualTo(RuleOutcome.Match);
        await Assert.That(rule.Evaluate(Rules.Message(("MyProperty", "string"))).Outcome).IsEqualTo(RuleOutcome.NoMatch);
    }

    /// <summary>Returns the indexes of the orders that match.</summary>
    private static string Select(IRuleEvaluator rule) => string.Join(
        ", ",
        Enumerable.Range(0, Orders.Length).Where(index =>
        {
            var (color, quantity, priority) = Orders[index];
            var message = new FakeMessagePropertyReader(
                Rules.ToProperties([("color", color), ("quantity", quantity), ("priority", priority)]),
                Rules.ToProperties([("Label", color), ("CorrelationId", priority)]));

            return rule.Evaluate(message).Outcome == RuleOutcome.Match;
        }));
}
