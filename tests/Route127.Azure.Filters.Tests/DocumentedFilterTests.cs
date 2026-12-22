using Route127.Azure.Broker;
using Route127.Testing;

namespace Route127.Azure.Filters.Tests;

/// <summary>
/// Expressions from https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-filter-examples, each with a message
/// that matches and one that does not.
/// </summary>
public class DocumentedFilterTests
{
    [Test]
    [Arguments("[Order Type] = 'priority'", "Order Type", "priority", "normal")]
    [Arguments("user.[HR-EmployeeID] = 'E123'", "HR-EmployeeID", "E123", "E124")]
    [Arguments("[http://schemas.microsoft.com/xrm/2011/Claims/EntityLogicalName] = 'account'",
        "http://schemas.microsoft.com/xrm/2011/Claims/EntityLogicalName", "account", "contact")]
    [Arguments("\"http://schemas.microsoft.com/xrm/2011/Claims/EntityLogicalName\" = 'account'",
        "http://schemas.microsoft.com/xrm/2011/Claims/EntityLogicalName", "account", "contact")]
    [Arguments("[Order]]Type] = 'priority'", "Order]Type", "priority", "normal")]
    [Arguments("user.CustomerName = 'O''Brien'", "CustomerName", "O'Brien", "OBrien")]
    [Arguments("user.CustomerName = 'North & South - Retail/Online'", "CustomerName", "North & South - Retail/Online", "North")]
    [Arguments("user.SuperHero like 'SuperMan%'", "SuperHero", "SuperMan2", "BatMan")]
    [Arguments("user.Code = 'discount%_code'", "Code", "discount%_code", "discount10code")]
    [Arguments("MessageProperty = 1", "MessageProperty", 1, 2)]
    [Arguments("MessageProperty > 1", "MessageProperty", 2, 1)]
    [Arguments("MessageProperty > 2.08", "MessageProperty", 3, 2)]
    [Arguments("StoreId IN('Store1', 'Store2', 'Store3')", "StoreId", "Store2", "Store4")]
    public async Task Filter_on_one_application_property(string expression, string name, object match, object other)
    {
        var rule = Rules.Compile(expression);

        await Assert.That(rule.Evaluate(Rules.Message((name, match))).Outcome).IsEqualTo(RuleOutcome.Match);
        await Assert.That(rule.Evaluate(Rules.Message((name, other))).Outcome).IsEqualTo(RuleOutcome.NoMatch);
    }

    [Test]
    [Arguments("sys.label LIKE '%bus%'", "Label", "a bus stop", "a stop")]
    [Arguments("sys.messageid = 'xxxx'", "MessageId", "xxxx", "XXXX")]
    [Arguments("sys.correlationid like 'abc-%'", "CorrelationId", "abc-1", "abd-1")]
    public async Task Filter_on_one_system_property(string expression, string name, string match, string other)
    {
        var rule = Rules.Compile(expression);

        await Assert.That(rule.Evaluate(Rules.SystemMessage((name, match))).Outcome).IsEqualTo(RuleOutcome.Match);
        await Assert.That(rule.Evaluate(Rules.SystemMessage((name, other))).Outcome).IsEqualTo(RuleOutcome.NoMatch);
    }

    [Test]
    [Arguments("order-123", 10, RuleOutcome.Match)]
    [Arguments("return-1", 11, RuleOutcome.Match)]
    [Arguments("order-123", 9, RuleOutcome.NoMatch)]
    [Arguments("other", 10, RuleOutcome.NoMatch)]
    public async Task Filter_with_AND_and_OR(string code, int quantity, RuleOutcome expected)
    {
        var rule = Rules.Compile("(user.Code LIKE 'order-%' OR user.Code LIKE 'return-%') AND user.Quantity >= 10");

        await Assert.That(rule.Evaluate(Rules.Message(("Code", code), ("Quantity", quantity))).Outcome).IsEqualTo(expected);
    }

    [Test]
    [Arguments("Store9", "Store1", RuleOutcome.Match)]
    [Arguments("Store1", "Store9", RuleOutcome.Match)]
    [Arguments("Store1", "Store2", RuleOutcome.NoMatch)]
    public async Task Filter_with_NOT_IN(string to, string storeId, RuleOutcome expected)
    {
        var rule = Rules.Compile("sys.To NOT IN ('Store1','Store2') OR StoreId NOT IN ('Store1','Store2')");
        var message = new FakeMessagePropertyReader(Rules.ToProperties([("StoreId", storeId)]), Rules.ToProperties([("To", to)]));

        await Assert.That(rule.Evaluate(message).Outcome).IsEqualTo(expected);
    }

    [Test]
    [Arguments("DateTimeMp2-DateTimeMp1 <= @timespan")]
    [Arguments("(DateTimeMp2-DateTimeMp1) <= @timespan")]
    public async Task Filter_on_the_time_between_two_properties(string expression)
    {
        var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var rule = Rules.Compile(expression, ("@timespan", TimeSpan.FromHours(1)));

        await Assert.That(rule.Evaluate(Rules.Message(("DateTimeMp1", start), ("DateTimeMp2", start.AddHours(1)))).Outcome)
            .IsEqualTo(RuleOutcome.Match);
        await Assert.That(rule.Evaluate(Rules.Message(("DateTimeMp1", start), ("DateTimeMp2", start.AddHours(2)))).Outcome)
            .IsEqualTo(RuleOutcome.NoMatch);
    }

    [Test]
    public async Task Filter_on_a_time_parameter()
    {
        var time = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var rule = Rules.Compile("DateTimeMp < @dtParam", ("@dtParam", time));

        await Assert.That(rule.Evaluate(Rules.Message(("DateTimeMp", time.AddTicks(-1)))).Outcome).IsEqualTo(RuleOutcome.Match);
        await Assert.That(rule.Evaluate(Rules.Message(("DateTimeMp", time))).Outcome).IsEqualTo(RuleOutcome.NoMatch);
    }
}
