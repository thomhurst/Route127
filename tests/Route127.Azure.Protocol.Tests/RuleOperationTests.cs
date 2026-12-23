using Microsoft.Extensions.Time.Testing;
using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Management;
using Route127.Testing;
using static Route127.Azure.Protocol.Tests.ManagementFixture;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Tests the operations that add, remove and list the rules of a subscription.</summary>
public class RuleOperationTests
{
    private const string Add = "com.microsoft:add-rule";
    private const string Remove = "com.microsoft:remove-rule";
    private const string List = "com.microsoft:enumerate-rules";
    private const string ArgumentError = "com.microsoft:argument-error";
    private const string OutOfRange = "com.microsoft:argument-out-of-range";

    // The name of a topic can contain the separator of the path.
    private const string Topic = "eu/orders";
    private const string Subscription = "audit";
    private const string Path = Topic + "/Subscriptions/" + Subscription;

    // The compiler of CreateWithRealBroker refuses only this one.
    private const string InvalidExpression = "a =";

    private const string MaxInt = "71 7f ff ff ff";

    private static readonly string TrueDescription = Map(("sql-filter", Map(("expression", Text("1=1")))));

    private readonly FakeBroker _broker = new();
    private readonly ManagementFixture _fixture;

    public RuleOperationTests()
    {
        Create(_broker.Namespace);
        _fixture = new ManagementFixture(_broker, new FakeMessageEntity(Path, EntityKind.Subscription));
    }

    public static IEnumerable<(string Key, string Filter, RuleFilter Expected)> Filters()
    {
        yield return ("sql-filter", Map(("expression", Text("a = 1"))), new SqlFilter("a = 1"));

        // The .NET SDK sends its true and false filters like this.
        yield return ("sql-filter", Map(("expression", Text("1=1"))), new SqlFilter("1=1"));
        yield return ("sql-filter", Map(("expression", Text("1=0"))), new SqlFilter("1=0"));
        yield return ("correlation-filter", Map(("label", Text("red")), ("to", "40")), new CorrelationFilter { Label = "red" });
    }

    [Test]
    [MethodDataSource(nameof(Filters))]
    public async Task Rule_is_added_with_and_without_an_action(string key, string filter, RuleFilter expected)
    {
        var action = Map(("expression", Text("SET a = 2")));

        var plain = _fixture.Send(Add, ("rule-name", Text("plain")), ("rule-description", Map((key, filter), ("sql-rule-action", "40"))));
        var acting = _fixture.Send(
            Add, ("rule-name", Text("acting")), ("rule-description", Map((key, filter), ("sql-rule-action", action))));

        await Assert.That(plain).IsEqualTo(new TestResponse(null, "53 01", Ok, EmptyMap));
        await Assert.That(acting).IsEqualTo(plain);
        await Assert.That(_broker.Namespace.GetRule(Topic, Subscription, "plain")).IsEqualTo(new RuleDescription("plain", expected));
        await Assert.That(_broker.Namespace.GetRule(Topic, Subscription, "acting"))
            .IsEqualTo(new RuleDescription("acting", expected, new RuleAction("SET a = 2")));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Duplicate_name_is_refused_with_a_text_that_ends_in_the_name(bool usesRealBroker)
    {
        var fixture = usesRealBroker ? CreateWithRealBroker(out _) : _fixture;

        var response = fixture.Send(Add, ("rule-name", Text("$default")), ("rule-description", TrueDescription));

        await AssertFailure(
            response, 409, "com.microsoft:entity-already-exists", $"The messaging entity '{Path}/Rules/$default' already exists.");
    }

    [Test]
    public async Task Expression_that_does_not_compile_adds_nothing()
    {
        var fixture = CreateWithRealBroker(out var manager);

        var response = fixture.Send(
            Add, ("rule-name", Text("r")), ("rule-description", Map(("sql-filter", Map(("expression", Text(InvalidExpression)))))));

        await AssertFailure(response, 400, ArgumentError, "Error at position 3.");
        await Assert.That(manager.GetRule(Topic, Subscription, "r")).IsNull();
    }

    [Test]
    public async Task Real_broker_adds_lists_and_removes_a_rule()
    {
        var fixture = CreateWithRealBroker(out var manager);

        await Assert.That(fixture.Send(Add, ("rule-name", Text("a")), ("rule-description", TrueDescription)).Properties).IsEqualTo(Ok);
        fixture.Send(List, ("skip", "54 00"), ("top", MaxInt));
        await Assert.That(ReadNames(fixture.LastReply)).IsEquivalentTo(["$Default", "a"]);
        fixture.Send(List, ("skip", MaxInt), ("top", MaxInt));
        await Assert.That(fixture.Responses[^1].Properties).IsEqualTo(NothingFound);
        await Assert.That(fixture.Send(Remove, ("rule-name", Text("A"))).Properties).IsEqualTo(Ok);
        await Assert.That(manager.ListRules(Topic, Subscription, 0, 10).Select(rule => rule.Name)).IsEquivalentTo(["$Default"]);
    }

    [Test]
    [Arguments("$Default")]
    [Arguments("other")]
    public async Task Rule_is_removed(string name)
    {
        AddRules("other");

        var response = _fixture.Send(Remove, ("rule-name", Text(name)));

        await Assert.That(response).IsEqualTo(new TestResponse(null, "53 01", Ok, EmptyMap));
        await Assert.That(_broker.Namespace.GetRule(Topic, Subscription, name)).IsNull();
        await Assert.That(_broker.Namespace.ListRules(Topic, Subscription, 0, 10).Count).IsEqualTo(1);
    }

    [Test]
    public async Task Missing_rule_cannot_be_removed()
    {
        var response = _fixture.Send(Remove, ("rule-name", Text("other")));

        await AssertFailure(
            response, 404, "amqp:not-found", $"The messaging entity 'sb://bus.example/{Path}/Rules/other' could not be found.");
    }

    [Test]
    public async Task Subscription_that_is_deleted_during_the_request_is_not_found()
    {
        _broker.Namespace.DeleteSubscription(Topic, Subscription);

        await AssertFailure(
            _fixture.Send(Add, ("rule-name", Text("r")), ("rule-description", TrueDescription)),
            404, "amqp:not-found", $"The messaging entity 'sb://bus.example/{Path}' could not be found.");
        await AssertFailure(_fixture.Send(Remove, ("rule-name", Text("r"))), 404, "amqp:not-found", "could not be found");
        await Assert.That(_fixture.Send(List, ("skip", "54 00"), ("top", "54 01")).Properties).IsEqualTo(NothingFound);
    }

    [Test]
    public async Task List_has_the_exact_types()
    {
        _broker.Namespace.DeleteRule(Topic, Subscription, "$Default");
        _broker.Namespace.CreateRule(
            Topic, Subscription, new RuleDescription("r", new TrueFilter()) { CreatedAt = DateTimeOffset.UnixEpoch.AddSeconds(1) });

        var response = _fixture.Send(List, ("skip", "54 00"), ("top", "54 64"));

        const string Rule =
            "00 80 00 00 01 37 00 00 00 04 c0 23 04 " // The rule, with its true filter, empty action, name and time.
            + "00 80 00 00 00 13 70 00 00 07 45 00 80 00 00 01 37 00 00 00 05 45 a1 01 72 83 00 00 00 00 00 00 03 e8";
        const string Entry = "c1 42 02 a1 10 72 75 6c 65 2d 64 65 73 63 72 69 70 74 69 6f 6e " + Rule;
        await Assert.That(response.Properties).IsEqualTo(Ok);
        await Assert.That(response.Body).IsEqualTo("00 53 77 c1 4f 02 a1 05 72 75 6c 65 73 c0 45 01 " + Entry);
    }

    [Test]
    [Arguments("54 00", MaxInt, "$Default,a,b,c")]
    [Arguments("43", "54 04", "$Default,a,b,c")]
    [Arguments("54 01", "54 02", "a,b")]
    [Arguments("54 02", "54 02", "b,c")]
    [Arguments("54 03", MaxInt, "c")]
    [Arguments("54 00", "80 ff ff ff ff ff ff ff ff", "$Default,a,b,c")]
    [Arguments("54 04", "54 01", "")]
    [Arguments("54 00", "54 00", "")]
    [Arguments(MaxInt, MaxInt, "")]
    [Arguments("81 00 00 00 01 00 00 00 00", "54 01", "")]
    public async Task List_returns_the_page_in_the_order_of_names(string skip, string top, string expected)
    {
        AddRules("c", "a", "b");

        var response = _fixture.Send(List, ("skip", skip), ("top", top));

        if (expected.Length == 0)
        {
            await Assert.That(response).IsEqualTo(new TestResponse(null, "53 01", NothingFound, EmptyMap));
            return;
        }

        await Assert.That(response.Properties).IsEqualTo(Ok);
        await Assert.That(string.Join(',', ReadNames(_fixture.LastReply))).IsEqualTo(expected);
    }

    [Test]
    public async Task List_of_a_subscription_without_rules_finds_nothing()
    {
        _broker.Namespace.DeleteRule(Topic, Subscription, "$Default");

        var response = _fixture.Send(List, ("skip", "54 00"), ("top", MaxInt));

        await Assert.That(response).IsEqualTo(new TestResponse(null, "53 01", NothingFound, EmptyMap));
    }

    [Test]
    public async Task List_that_is_too_large_is_refused_and_works_in_pages()
    {
        // The largest values that the broker accepts.
        var value = PropertyValue.FromString(new string('v', 32_000));
        var filter = new CorrelationFilter { Properties = new Dictionary<string, PropertyValue> { ["a"] = value, ["b"] = value } };
        for (var i = 0; i < 300; i++)
        {
            _broker.Namespace.CreateRule(Topic, Subscription, new RuleDescription($"r{i:d3}", filter));
        }

        await AssertFailure(
            _fixture.Send(List, ("skip", "54 00"), ("top", MaxInt)),
            403, "amqp:link:message-size-exceeded", $"at most {EnumerateRulesOperation.MaxReplySize} bytes");

        // .NET asks for 100 rules at a time.
        await Assert.That(_fixture.Send(List, ("skip", "54 01"), ("top", "54 64")).Properties).IsEqualTo(Ok);
        await Assert.That(ReadNames(_fixture.LastReply).Count).IsEqualTo(100);
    }

    [Test]
    public async Task List_above_the_limit_of_the_link_is_refused_and_works_in_pages()
    {
        for (var i = 0; i < 20; i++)
        {
            _broker.Namespace.CreateRule(Topic, Subscription, new RuleDescription($"r{i:d3}", new SqlFilter("a = 1")));
        }

        _fixture.Send(List, ("skip", "54 00"), ("top", MaxInt));
        var size = _fixture.LastReply.Length;
        _fixture.LimitReplies(size - 1);

        await AssertFailure(
            _fixture.Send(List, ("skip", "54 00"), ("top", MaxInt)),
            403, "amqp:link:message-size-exceeded", $"at most {size - 1} bytes");
        await Assert.That(_fixture.Send(List, ("skip", "54 00"), ("top", "54 0a")).Properties).IsEqualTo(Ok);
        await Assert.That(ReadNames(_fixture.LastReply).Count).IsEqualTo(10);

        // The room for the rest of the reply is an estimate, which is at most 100 bytes too large.
        _fixture.LimitReplies(size + 100);

        await Assert.That(_fixture.Send(List, ("skip", "54 00"), ("top", MaxInt)).Properties).IsEqualTo(Ok);
        await Assert.That(ReadNames(_fixture.LastReply).Count).IsEqualTo(21);
    }

    public static IEnumerable<(string Operation, string Key, string? Value, string Condition, string Error)> InvalidValues()
    {
        var longName = Text(new string('n', 51));
        yield return (Add, "rule-name", null, ArgumentError, "The name of the rule is missing or empty.");
        yield return (Add, "rule-name", "40", ArgumentError, "The name of the rule is missing or empty.");
        yield return (Add, "rule-name", Text(""), ArgumentError, "The name of the rule is missing or empty.");
        yield return (Add, "rule-name", "54 01", ArgumentError, "'rule-name' is not a string");
        yield return (Add, "rule-name", longName, ArgumentError, "more than 50 characters");
        yield return (Add, "rule-description", null, ArgumentError, "'rule-description' is missing or is not a map");
        yield return (Add, "rule-description", "40", ArgumentError, "'rule-description' is missing or is not a map");
        yield return (Add, "rule-description", "45", ArgumentError, "'rule-description' is missing or is not a map");
        yield return (Add, "rule-description", Map(), ArgumentError, "The rule has no filter.");
        yield return (
            Add, "rule-description", Map(("sql-filter", Map(("expression", Text("1=1")))), ("correlation-filter", Map())),
            ArgumentError, "The rule has two filters.");
        yield return (Add, "rule-description", Map(("sql-filter", Text("1=1"))), ArgumentError, "'sql-filter' is missing or is not a map");
        yield return (Remove, "rule-name", null, ArgumentError, "The key 'rule-name' is missing.");
        yield return (Remove, "rule-name", "40", ArgumentError, "The key 'rule-name' is missing.");
        yield return (Remove, "rule-name", Text(""), ArgumentError, "The name of the rule is missing or empty.");
        yield return (Remove, "rule-name", "54 01", ArgumentError, "'rule-name' is not a string");
        yield return (Remove, "rule-name", longName, ArgumentError, "more than 50 characters");
        foreach (var key in (string[])["skip", "top"])
        {
            yield return (List, key, null, ArgumentError, $"The key '{key}' is missing.");
            yield return (List, key, "40", ArgumentError, $"The key '{key}' is missing.");
            yield return (List, key, Text("1"), ArgumentError, $"'{key}' is not an integer");
            yield return (List, key, "54 ff", OutOfRange, $"The value of '{key}' must not be negative.");
            yield return (List, key, "81 80 00 00 00 00 00 00 00", OutOfRange, $"The value of '{key}' must not be negative.");
        }
    }

    [Test]
    [MethodDataSource(nameof(InvalidValues))]
    public async Task Missing_or_wrong_value_is_refused_and_changes_nothing(
        string operation, string key, string? value, string condition, string error)
    {
        var body = GetValidBody(operation).Where(entry => entry.Key != key).ToList();
        if (value is not null)
        {
            body.Add((key, value));
        }

        var response = _fixture.Send(operation, [.. body]);

        await AssertFailure(response, 400, condition, error);
        await Assert.That(_broker.Namespace.ListRules(Topic, Subscription, 0, 10).Select(rule => rule.Name)).IsEquivalentTo(["$Default"]);
    }

    [Test]
    [MatrixDataSource]
    public async Task Only_a_subscription_has_rules(
        [Matrix(Add, Remove, List)] string operation,
        [Matrix(EntityKind.Queue, EntityKind.Topic, EntityKind.DeadLetterQueue, EntityKind.TransferDeadLetterQueue)] EntityKind kind)
    {
        var path = kind switch
        {
            EntityKind.DeadLetterQueue => Path + "/$DeadLetterQueue",
            EntityKind.TransferDeadLetterQueue => Path + "/$Transfer/$DeadLetterQueue",
            _ => Topic,
        };
        var fixture = new ManagementFixture(_broker, new FakeMessageEntity(path, kind));

        var response = fixture.Send(operation, GetValidBody(operation));

        await AssertFailure(response, 400, "amqp:not-allowed", "Only a subscription has rules.");
        await Assert.That(_broker.Namespace.ListRules(Topic, Subscription, 0, 10).Select(rule => rule.Name)).IsEquivalentTo(["$Default"]);
    }

    [Test]
    public async Task Truncated_and_random_requests_never_cause_an_exception()
    {
        var description = Map(
            ("correlation-filter", Map(("label", Text("a")), ("properties", Map(("k", "54 01"), ("t", "83 00 00 00 00 00 00 03 e8"))))),
            ("sql-rule-action", Map(("expression", Text("SET a = 1")))));
        byte[][] requests =
        [
            CreateRequest([("operation", Text(Add))], Map(("rule-name", Text("r")), ("rule-description", description))),
            CreateRequest([("operation", Text(List))], Map(("skip", "54 00"), ("top", MaxInt))),
            CreateRequest([("operation", Text(Remove))], Map(("rule-name", Text("r")))),
        ];

        await AssertNeverThrows(_fixture, requests, seed: 127);
    }

    private static (string Key, string Value)[] GetValidBody(string operation) => operation switch
    {
        Add => [("rule-name", Text("r")), ("rule-description", TrueDescription)],
        Remove => [("rule-name", Text("$Default"))],
        _ => [("skip", "54 00"), ("top", "54 01")],
    };

    /// <summary>Uses the real namespace manager, whose paths and error texts the replies depend on.</summary>
    private static ManagementFixture CreateWithRealBroker(out INamespaceManager manager)
    {
        var compiler = new FakeRuleCompiler(rule => rule.Filter is SqlFilter { Expression: InvalidExpression }
            ? new BrokerResult<IRuleEvaluator>(new BrokerError(BrokerErrorCode.InvalidArgument, "Error at position 3."), null)
            : new BrokerResult<IRuleEvaluator>(default, FakeRuleEvaluator.MatchNone()));
        var broker = new Broker.Broker(
            new BrokerClocks(new FakeTimeProvider(), new FakeTimeProvider()), new MessageRewriter(), new MessagePropertyReaderFactory(),
            compiler);
        manager = broker.Namespace;
        Create(manager);
        return new ManagementFixture(broker, Path);
    }

    private static List<string> ReadNames(byte[] reply)
    {
        var body = new AmqpReader(SectionScanner.Scan(reply).Body.Slice(reply));
        body.ReadDescriptor();
        var rules = body.ReadMap(out _);
        rules.ReadString();
        var names = new List<string>();
        var list = rules.ReadList(out _);
        while (!list.AtEnd)
        {
            var entry = list.ReadMap(out _);
            entry.ReadString();
            entry.ReadDescriptor();
            var rule = entry.ReadList(out _);
            rule.Skip();
            rule.Skip();
            names.Add(rule.ReadString());
        }

        return names;
    }

    private static void Create(INamespaceManager manager)
    {
        var isCreated = manager.CreateTopic(new TopicDescription(Topic)).IsSuccess
            && manager.CreateSubscription(new SubscriptionDescription(Topic, Subscription), new RuleDescription("$Default", new TrueFilter())).IsSuccess;
        if (!isCreated)
        {
            throw new InvalidOperationException("The subscription was not created.");
        }
    }

    private void AddRules(params string[] names)
    {
        foreach (var name in names)
        {
            _broker.Namespace.CreateRule(Topic, Subscription, new RuleDescription(name, new TrueFilter()));
        }
    }
}
