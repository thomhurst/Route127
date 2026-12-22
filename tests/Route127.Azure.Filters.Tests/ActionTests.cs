using Route127.Azure.Broker;
using Route127.Testing;

namespace Route127.Azure.Filters.Tests;

/// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-messaging-sql-rule-action</remarks>
public class ActionTests
{
    private const string SomeGuid = "00112233-4455-6677-8899-aabbccddeeff";

    private static readonly DateTimeOffset Time = new(2030, 1, 2, 3, 4, 5, TimeSpan.Zero);

    /// <summary>Each case has the action, the value of the property <c>a</c> before it, and the value after it.</summary>
    public static IEnumerable<(string Action, object? Before, object? After)> Values() =>
    [
        // Another type replaces the value and its type.
        ("SET a = 'x'", "y", "x"),
        ("SET a = 'x'", 1, "x"),
        ("SET a = 'x'", true, "x"),
        ("SET a = 'x'", new byte[] { 1 }, "x"),
        ("SET a = 'x'", null, "x"),
        ("SET a = 5", "y", 5L),
        ("SET a = 5", Time, 5L),
        ("SET a = 1.5", 1, 1.5),
        ("SET a = TRUE", 1, true),

        // Expressions, on the original value.
        ("SET a = a / 2", 5, 2L),
        ("SET a = -(a + 1) * 2", 5, -12L),
        ("SET a = @p", 1, 7),
        ("SET a = @P", 1, 7),

        // A string takes the type of the existing value.
        ($"SET a = '{SomeGuid}'", Guid.Empty, new Guid(SomeGuid)),
        ($"SET a = '{{{SomeGuid.ToUpperInvariant()}}}'", Guid.Empty, new Guid(SomeGuid)),
        ("SET a = '2030-01-02T03:04:05Z'", Time.AddDays(1), Time),
        ("SET a = '2030-01-02T05:04:05+02:00'", Time.AddDays(1), Time),
        ("SET a = '2030-01-02 03:04:05'", Time.AddDays(1), Time),
        ("SET a = '01/02/2030 03:04:05'", Time.AddDays(1), Time),
        ("SET a = '2030-01-02T03:04:05.5'", Time, Time.AddMilliseconds(500)),
        ("SET a = '2030-01-02 03:04'", Time, Time.AddSeconds(-5)),
        ("SET a = '01/02/2030 03:04:05 +00:00'", Time.AddDays(1), Time),
        ("SET a = '1/2/2030 3:04:05 AM'", Time.AddDays(1), Time),
        ("SET a = 'Wed, 02 Jan 2030 03:04:05 GMT'", Time.AddDays(1), Time),
        ("SET a = '01/02/2030'", Time, new DateTimeOffset(2030, 1, 2, 0, 0, 0, TimeSpan.Zero)),
        ("SET a = '0001-01-01'", Time, DateTimeOffset.MinValue),
        ("SET a = '01:02:03'", TimeSpan.Zero, new TimeSpan(1, 2, 3)),
        ("SET a = '-1.00:00:00'", TimeSpan.Zero, TimeSpan.FromDays(-1)),
        ("SET a = 'http://example.com/b'", new Uri("http://example.com/a"), new Uri("http://example.com/b")),
        ("SET a = 'b/c'", new Uri("http://example.com/a"), new Uri("b/c", UriKind.Relative)),

        // The constant NULL is a value.
        ("SET a = NULL", 1, null),
        ("SET a = (NULL)", 1, null),
        ("SET a = @null", 1, null),
    ];

    [Test]
    [MethodDataSource(nameof(Values))]
    public async Task Set_changes_the_value_of_an_existing_property(string action, object? before, object? after)
    {
        await Assert.That(Run(action, Rules.Message(("a", before)))).IsEqualTo($"a={Describe(Rules.ToValue(after))}");
    }

    [Test]
    [Arguments("SET a = missing")]
    [Arguments("SET a = missing + 1")]
    [Arguments("SET a = empty")]
    [Arguments("SET a = encoded")]
    [Arguments("SET a = sys.Label")]
    [Arguments("SET a = -NULL")]
    public async Task Unknown_value_changes_nothing(string action)
    {
        var message = Rules.Message(("a", 1), ("empty", null), ("encoded", PropertyValue.FromEncoded([0x73, 0, 0, 0, 0x41])));

        await Assert.That(Run(action, message)).IsEqualTo("");
    }

    [Test]
    [Arguments("SET a = 'x'", "a=String x")]
    [Arguments("SET user.a = 'x'", "a=String x")]
    [Arguments("SET [a b] = 1", "a b=Int64 1")]
    [Arguments("SET \"a\" = 1", "a=Int64 1")]
    [Arguments("SET a = '01:02:03'", "a=String 01:02:03")]
    [Arguments("SET a = NULL", "a=Null")]
    [Arguments("SET a = missing", "")]
    public async Task Set_creates_a_property_without_conversion(string action, string expected)
    {
        await Assert.That(Run(action, Rules.Message())).IsEqualTo(expected);
    }

    [Test]
    [Arguments("SET a = ''", "Guid")]
    [Arguments("SET a = 'secret'", "Guid")]
    [Arguments("SET a = 'secret'", "DateTime")]
    [Arguments("SET a = '10:00'", "DateTime")]
    [Arguments("SET a = '00:00'", "DateTime")]
    [Arguments("SET a = '00:00:00'", "DateTime")]
    [Arguments("SET a = 'January 2'", "DateTime")]
    [Arguments("SET a = '01/02'", "DateTime")]
    [Arguments("SET a = '01/02 03:04:05'", "DateTime")]
    [Arguments("SET a = 'secret'", "TimeSpan")]
    [Arguments("SET a = '25:00:00:00:00'", "TimeSpan")]
    [Arguments("SET a = 'http://'", "Uri")]
    public async Task String_that_cannot_be_converted_is_an_error_without_values(string action, string kind)
    {
        object existing = kind switch
        {
            "Guid" => Guid.Empty,
            "DateTime" => Time,
            "TimeSpan" => TimeSpan.Zero,
            _ => new Uri("http://example.com"),
        };

        await Assert.That(Rules.Compile(new TrueFilter(), new RuleAction(action)).Evaluate(Rules.Message(("a", existing))))
            .IsEqualTo(new RuleEvaluation(
                RuleOutcome.Error, null, $"The new value of 'a' cannot be converted to the type {kind} of the property.", ActionFailed: true));
    }

    [Test]
    [Arguments("SET Priority = 'high'")]
    [Arguments("set PRIORITY = 'high'")]
    [Arguments("Set User.priority = 'high'")]
    public async Task Names_and_keywords_have_no_case(string action)
    {
        var rule = Rules.Compile(new TrueFilter(), new RuleAction(action));

        var changed = Rules.Apply(rule, Rules.Message(("priority", "low")));

        await Assert.That(changed.TryGetUser("priority", out var value)).IsTrue();
        await Assert.That(value).IsEqualTo(PropertyValue.FromString("high"));
    }

    [Test]
    [Arguments("REMOVE a", "a=removed")]
    [Arguments("remove A", "A=removed")]
    [Arguments("REMOVE user.[a]", "a=removed")]
    [Arguments("REMOVE missing", "")]
    public async Task Remove_removes_a_property_that_exists(string action, string expected)
    {
        await Assert.That(Run(action, Rules.Message(("a", 1)))).IsEqualTo(expected);
    }

    [Test]
    [Arguments("SET a = 1 SET b = 2", "a=Int64 1;b=Int64 2")]
    [Arguments("SET a = 1, SET b = 2", "a=Int64 1;b=Int64 2")]
    [Arguments("SET a = 1; SET b = 2;", "a=Int64 1;b=Int64 2")]
    [Arguments("SET a = 1;, SET b = 2", "a=Int64 1;b=Int64 2")]
    [Arguments("SET a = 1; SET b = a + 1", "a=Int64 1;b=Int64 2")]
    [Arguments("SET a = 1; SET A = a + 1; SET a = a + 1", "a=Int64 3")]
    [Arguments("SET x = 5; REMOVE x", "x=removed")]
    [Arguments("SET a = 5; REMOVE a", "")]
    [Arguments("REMOVE x; SET a = x", "x=removed")]
    [Arguments("REMOVE x; SET X = 2", "X=Int64 2")]
    [Arguments("REMOVE t; SET t = '01:00:00'", "t=String 01:00:00")]
    [Arguments("SET a = NULL; SET b = a", "a=Null")]
    [Arguments("SET t = 1; SET t = '01:00:00'", "t=String 01:00:00")]
    [Arguments("SET sys.Label = 'l'; SET a = sys.Subject", "sys.Label=String l;a=String l")]
    [Arguments("SET sys.Label = 'l'; SET a = property('sys.label')", "sys.Label=String l;a=String l")]
    [Arguments("SET sys.To = NULL; SET a = sys.To", "sys.To=Null")]
    [Arguments("SET To = 'user'; SET sys.To = 'system'", "To=String user;sys.To=String system")]
    public async Task Later_statements_see_earlier_changes(string action, string expected)
    {
        var message = new FakeMessagePropertyReader(
            Rules.ToProperties([("x", 1), ("t", TimeSpan.Zero)]), Rules.ToProperties([("To", "to")]));

        await Assert.That(Run(action, message)).IsEqualTo(expected);
    }

    [Test]
    [Arguments("SET Color = 1; REMOVE color", "color=removed")]
    [Arguments("REMOVE color; SET Color = 1", "Color=Int64 1")]
    [Arguments("SET Color = 1; REMOVE color; SET a = COLOR", "color=removed")]
    public async Task Statements_find_a_property_in_any_case(string action, string expected)
    {
        await Assert.That(Run(action, Rules.Message(("COLOR", "red")))).IsEqualTo(expected);
    }

    [Test]
    public async Task Filter_sees_the_original_message()
    {
        var rule = Rules.Compile(new SqlFilter("a = 1"), new RuleAction("SET a = 2"));
        var message = Rules.Message(("a", 1));

        await Assert.That(rule.Evaluate(message).Outcome).IsEqualTo(RuleOutcome.Match);
        await Assert.That(rule.Evaluate(message).Outcome).IsEqualTo(RuleOutcome.Match);
    }

    [Test]
    public async Task New_identifier_is_a_guid()
    {
        var changes = Rules.Compile(new TrueFilter(), new RuleAction("SET a = newid()")).Evaluate(Rules.Message()).Changes!;

        await Assert.That(changes.Single().Value.Kind).IsEqualTo(PropertyValueKind.Guid);
    }

    /// <summary>The action on https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-filter-examples.</summary>
    [Test]
    public async Task Documented_action()
    {
        const string Action = "SET quantity = quantity / 2; REMOVE priority;SET sys.CorrelationId = 'low';";
        var message = Rules.Message(("color", "red"), ("quantity", 10), ("priority", "high"));

        await Assert.That(Run(Action, message)).IsEqualTo("quantity=Int64 5;priority=removed;sys.CorrelationId=String low");
    }

    public static IEnumerable<(string Name, string Value, object Expected)> SystemProperties() =>
    [
        ("ContentType", "'x'", "x"),
        ("CorrelationId", "'x'", "x"),
        ("Label", "'x'", "x"),
        ("Label", "''", ""),
        ("MessageId", "'é'", "é"),
        ("PartitionKey", "'x'", "x"),
        ("ReplyTo", "'x'", "x"),
        ("ReplyToSessionId", "'x'", "x"),
        ("SessionId", "'x'", "x"),
        ("To", "'x'", "x"),
        ("To", "@string", "text"),
        ("TimeToLive", "'00:01:00'", TimeSpan.FromMinutes(1)),
        ("TimeToLive", "'00:00:00.001'", TimeSpan.FromMilliseconds(1)),
        ("TimeToLive", "'49.17:02:47.295'", TimeSpan.FromMilliseconds(4294967295)),
        ("TimeToLive", "@duration", TimeSpan.FromMinutes(2)),
        ("TimeToLive", "@duration + @duration", TimeSpan.FromMinutes(4)),
        ("ScheduledEnqueueTimeUtc", "'2030-01-02T03:04:05Z'", Time),
        ("ScheduledEnqueueTimeUtc", "@time + @duration", Time.AddMinutes(2)),
    ];

    [Test]
    [MethodDataSource(nameof(SystemProperties))]
    public async Task Set_changes_a_system_property(string name, string value, object expected)
    {
        var existing = name switch
        {
            "TimeToLive" => PropertyValue.FromTimeSpan(TimeSpan.FromDays(1)),
            "ScheduledEnqueueTimeUtc" => PropertyValue.FromDateTime(Time.AddDays(1)),
            _ => PropertyValue.FromString("old"),
        };
        var change = $"sys.{name}={Describe(Rules.ToValue(expected))}";

        // The type is fixed, so it does not matter whether the message has a value.
        await Assert.That(Run($"SET sys.{name} = {value}", Rules.SystemMessage((name, existing)))).IsEqualTo(change);
        await Assert.That(Run($"set SYS.{name.ToUpperInvariant()} = {value}", Rules.Message())).IsEqualTo(change);
        await Assert.That(Run($"SET sys.{name} = NULL", Rules.SystemMessage((name, existing)))).IsEqualTo($"sys.{name}=Null");
        await Assert.That(Run($"SET sys.{name} = missing", Rules.SystemMessage((name, existing)))).IsEqualTo("");
    }

    [Test]
    public async Task Subject_is_the_label()
    {
        await Assert.That(Run("SET sys.Subject = 'x'; SET sys.Label = 'y'", Rules.Message())).IsEqualTo("sys.Label=String y");
    }

    [Test]
    [Arguments("Label", "5")]
    [Arguments("MessageId", "newid()")]
    [Arguments("PartitionKey", "TRUE")]
    [Arguments("ContentType", "'é'")]
    [Arguments("TimeToLive", "5")]
    [Arguments("TimeToLive", "'secret'")]
    [Arguments("TimeToLive", "'-00:00:01'")]
    [Arguments("TimeToLive", "'00:00:00'")]
    [Arguments("TimeToLive", "'00:00:00.0009999'")]
    [Arguments("TimeToLive", "'49.17:02:47.296'")]
    [Arguments("TimeToLive", "@time")]
    [Arguments("ScheduledEnqueueTimeUtc", "'secret'")]
    [Arguments("ScheduledEnqueueTimeUtc", "'00:00'")]
    [Arguments("ScheduledEnqueueTimeUtc", "'January 2'")]
    [Arguments("ScheduledEnqueueTimeUtc", "@duration")]
    public async Task System_property_refuses_a_value_that_does_not_fit(string name, string value)
    {
        await Assert.That(Compile($"SET sys.{name} = {value}").Evaluate(Rules.Message())).IsEqualTo(new RuleEvaluation(
            RuleOutcome.Error, null, $"The new value of 'sys.{name}' has the wrong type or is out of range.", ActionFailed: true));
    }

    [Test]
    [Arguments("SET sys.Colour = 'x'")]
    [Arguments("SET sys.Colour = missing")]
    [Arguments("SET a = sys.Colour")]
    [Arguments("SET a = 1 + sys.Colour")]
    public async Task System_property_that_does_not_exist_is_an_error_at_evaluation(string action)
    {
        await Assert.That(Compile(action).Evaluate(Rules.Message())).IsEqualTo(new RuleEvaluation(
            RuleOutcome.Error, null, "The system property 'sys.Colour' does not exist.", ActionFailed: true));
    }

    [Test]
    public async Task One_evaluator_can_be_used_by_several_threads()
    {
        var rule = Compile("SET b = a + 1; SET c = b * 2; REMOVE a; SET sys.Label = name");
        var wrong = 0;

        Parallel.For(0, 20_000, new ParallelOptions { MaxDegreeOfParallelism = 8 }, i =>
        {
            var changes = rule.Evaluate(Rules.Message(("a", i), ("name", $"n{i}"))).Changes!;
            if (Describe(changes) != $"b=Int64 {i + 1};c=Int64 {(i + 1) * 2};a=removed;sys.Label=String n{i}")
            {
                Interlocked.Increment(ref wrong);
            }
        });

        await Assert.That(wrong).IsEqualTo(0);
    }

    private static IRuleEvaluator Compile(string action)
    {
        var result = Rules.TryCompileAction(
            action, ("@p", 7), ("@null", null), ("@string", "text"), ("@duration", TimeSpan.FromMinutes(2)), ("@time", Time));

        return result.IsSuccess ? result.Value : throw new InvalidOperationException(result.Error.Detail);
    }

    private static string Run(string action, IMessagePropertyReader message)
    {
        var result = Compile(action).Evaluate(message);

        return result.Outcome == RuleOutcome.Match && result.Changes is { } changes ? Describe(changes) : $"{result.Outcome}: {result.Error}";
    }

    private static string Describe(IReadOnlyList<PropertyChange> changes) => string.Join(
        ';',
        changes.Select(change => $"{(change.IsSystem ? "sys." : "")}{change.Name}={(change.IsRemoval ? "removed" : Describe(change.Value))}"));

    private static string Describe(PropertyValue value) => value.Kind switch
    {
        PropertyValueKind.Null => "Null",
        _ => FormattableString.Invariant($"{value.Kind} {value.Reference ?? value.Bits}"),
    };
}
