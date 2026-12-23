using System.Text;
using Route127.Azure.Broker;
using Route127.Azure.Filters;
using Route127.Testing;

namespace Route127.Azure.Admin.Tests;

public class SubscriptionHandlerTests
{
    private const string Subscription = "<SubscriptionDescription />";
    private const string Rule = """<RuleDescription><Filter i:type="TrueFilter" /></RuleDescription>""";
    private const string More = "To know more visit https://aka.ms/sbResourceMgrExceptions.  ";
    private const string NoTopic = "The incoming request is not recognized as a namespace policy put request. To know more visit https://aka.ms/sbResourceMgrExceptions. ";

    [Test]
    [Arguments("/a/b", "/a%2Fb", "Subscriptions", "Rules")]
    [Arguments("/a%2fb", "/A/B", "subscriptions", "rules")]
    [Arguments("/a%2Fb", "/a/b", "SUBSCRIPTIONS", "RULES")]
    public async Task Topic_name_with_a_slash_can_be_sent_plainly_or_encoded(
        string create, string use, string subscriptions, string rules)
    {
        var fixture = new HandlerFixture();
        fixture.Put(create, "<TopicDescription />");
        var subscription = $"{use}/{subscriptions}/s";
        var rule = $"{subscription}/{rules}/r";

        await Assert.That(fixture.Put(subscription, Subscription).StatusCode).IsEqualTo(201);
        await Assert.That(fixture.Put(rule, Rule).StatusCode).IsEqualTo(201);
        await Assert.That(fixture.Namespaces.GetRule("a/b", "s", "r")).IsNotNull();
        await Assert.That(fixture.Get(rule).Element("title")).IsEqualTo("r");
        await Assert.That(fixture.Get(subscription).Element("id"))
            .IsEqualTo($"sb://{Recording.Host}{subscription.Replace("%2F", "/")}");
        await Assert.That(fixture.Get($"{use}/{subscriptions}").Text())
            .Contains("/Subscriptions/s?api-version=2021-05</id>");
        await Assert.That(fixture.Get($"{subscription}/{rules}").Text()).Contains("/Subscriptions/s/Rules/r?api-version=2021-05</id>");
        await Assert.That(fixture.Send("DELETE", rule).StatusCode).IsEqualTo(200);
        await Assert.That(fixture.Send("DELETE", subscription).StatusCode).IsEqualTo(200);
        await Assert.That(fixture.Namespaces.GetSubscription("a/b", "s")).IsNull();
    }

    // The fixed parts of the path are also valid names.
    [Test]
    [Arguments("Subscriptions", "Subscriptions", "Subscriptions")]
    [Arguments("Subscriptions", "Rules", "Rules")]
    [Arguments("Rules/Rules", "Subscriptions", "Rules")]
    [Arguments("t", "Rules", "Subscriptions")]
    public async Task Names_can_be_those_of_the_collections(string topic, string subscription, string rule)
    {
        var fixture = new HandlerFixture();
        fixture.Put("/" + topic, "<TopicDescription />");
        var path = $"/{topic}/Subscriptions/{subscription}";

        fixture.Put(path, Subscription);
        fixture.Put($"{path}/Rules/{rule}", Rule);

        await Assert.That(fixture.Get(path).Element("SubscriptionDescription")).IsNotNull();
        await Assert.That(fixture.Get($"{path}/Rules/{rule}").Element("Name")).IsEqualTo(rule);
        await Assert.That(fixture.Get($"{path}/Rules").Element("title")).IsEqualTo("Rules");

        // Go sends this form.
        await Assert.That(fixture.Get($"{path}/Rules/?").Text()).Contains($"/Rules/{rule}?api-version=");
        await Assert.That(fixture.Get($"/{topic}/Subscriptions").Element("title")).IsEqualTo("Subscriptions");
        await Assert.That(fixture.Namespaces.ListRules(topic, subscription, 0, 100).Count).IsEqualTo(2);
    }

    [Test]
    public async Task Subscription_gets_the_usual_rule_or_the_one_of_the_request()
    {
        var fixture = CreateTopic();

        fixture.Put("/t/Subscriptions/usual", Subscription);
        fixture.Put(
            "/t/Subscriptions/own",
            """<SubscriptionDescription><DefaultRuleDescription><Filter i:type="SqlFilter"><SqlExpression>a = 1</SqlExpression></Filter><Action i:type="SqlRuleAction"><SqlExpression>SET b = 2</SqlExpression></Action><Name>first</Name></DefaultRuleDescription></SubscriptionDescription>""");

        await Assert.That(fixture.Namespaces.ListRules("t", "usual", 0, 100).Single().Name).IsEqualTo("$Default");
        await Assert.That(fixture.Get("/t/Subscriptions/usual/Rules/%24Default").Text()).Contains("<Filter i:type=\"TrueFilter\">");
        var own = fixture.Namespaces.ListRules("t", "own", 0, 100).Single();
        await Assert.That((own.Name, own.Filter is SqlFilter, own.Action?.SqlExpression)).IsEqualTo(("first", true, "SET b = 2"));
    }

    [Test]
    [Arguments("""<Filter i:type="TrueFilter" />""", "<SqlExpression>1=1</SqlExpression><CompatibilityLevel>20</CompatibilityLevel></Filter>")]
    [Arguments("""<Filter i:type="FalseFilter" />""", "<SqlExpression>1=0</SqlExpression><CompatibilityLevel>20</CompatibilityLevel></Filter>")]
    [Arguments("""<Filter i:type="SqlFilter"><SqlExpression>a = 1</SqlExpression></Filter>""", "<SqlExpression>a = 1</SqlExpression><CompatibilityLevel>20</CompatibilityLevel>")]
    [Arguments("""<Filter i:type="CorrelationFilter"><Label>x</Label></Filter>""", "<Filter i:type=\"CorrelationFilter\"><Label>x</Label></Filter>")]
    public async Task Filter_can_be_created_updated_and_read_with_and_without_an_action(string filter, string expected)
    {
        const string path = "/t/Subscriptions/s/Rules/r";
        const string action = """<Action i:type="SqlRuleAction"><SqlExpression>SET b = 2</SqlExpression></Action>""";
        var fixture = CreateSubscription(new RuleCompiler());

        var create = fixture.Put(path, $"<RuleDescription>{filter}</RuleDescription>");
        fixture.Clock.Advance(TimeSpan.FromMinutes(1));
        var get = fixture.Get(path);
        var update = fixture.Put(path, $"<RuleDescription>{filter}{action}</RuleDescription>", ifMatch: true);
        var updated = fixture.Get(path);

        await Assert.That((create.StatusCode, get.StatusCode, update.StatusCode, updated.StatusCode)).IsEqualTo((201, 200, 200, 200));
        await Assert.That(create.Text()).Contains(expected).And.Contains("<Action i:type=\"EmptyRuleAction\"/>");
        await Assert.That(get.Text()).Contains(expected).And.Contains("<Action i:type=\"EmptyRuleAction\"/>");
        await Assert.That(update.Text()).Contains(expected).And.Contains("<SqlExpression>SET b = 2</SqlExpression>");
        await Assert.That(updated.Text()).Contains(expected).And.Contains("<SqlExpression>SET b = 2</SqlExpression>");

        // An update keeps the time of creation.
        await Assert.That(create.Element("CreatedAt")).IsEqualTo("2026-01-02T03:04:05.678Z");
        await Assert.That(update.Element("CreatedAt")).IsEqualTo("2026-01-02T03:04:05.678Z");
        await Assert.That(updated.Element("CreatedAt")).IsEqualTo("2026-01-02T03:04:05.678Z");
    }

    [Test]
    [Arguments("LockDuration", "PT31S", "PT31S")]
    [Arguments("MaxDeliveryCount", "3", "3")]
    [Arguments("Status", "ReceiveDisabled", "ReceiveDisabled")]
    [Arguments("UserMetadata", "a &lt; b", "a < b")]
    [Arguments("DefaultMessageTimeToLive", "PT9M", "PT9M")]
    [Arguments("DeadLetteringOnMessageExpiration", "true", "true")]
    [Arguments("DeadLetteringOnFilterEvaluationExceptions", "false", "false")]
    [Arguments("EnableBatchedOperations", "false", "false")]
    [Arguments("AutoDeleteOnIdle", "PT7M", "PT7M")]
    [Arguments("ForwardTo", "t", $"sb://{Recording.Host}/t")]
    [Arguments("ForwardDeadLetteredMessagesTo", "t", $"sb://{Recording.Host}/t")]
    public async Task Setting_of_an_update_is_in_the_next_get(string element, string value, string expected)
    {
        var fixture = CreateSubscription();

        var update = fixture.Put(
            "/t/Subscriptions/s", $"<SubscriptionDescription><{element}>{value}</{element}></SubscriptionDescription>", ifMatch: true);

        await Assert.That(update.StatusCode).IsEqualTo(200);
        await Assert.That(update.Element(element)).IsEqualTo(expected);
        await Assert.That(fixture.Get("/t/Subscriptions/s").Element(element)).IsEqualTo(expected);
    }

    // The Go SDK sends it when the application sets SubscriptionProperties.DefaultRule:
    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/admin/admin_client_subscription.go#L415
    [Test]
    public async Task Update_with_a_default_rule_is_refused_and_changes_nothing()
    {
        var fixture = CreateSubscription();

        var response = fixture.Put(
            "/t/Subscriptions/s",
            """<SubscriptionDescription><DefaultRuleDescription><Filter i:type="FalseFilter" /></DefaultRuleDescription><MaxDeliveryCount>3</MaxDeliveryCount></SubscriptionDescription>""",
            ifMatch: true);

        await AssertError(
            response, 400,
            "SubCode=40000. Bad Request. DefaultRuleDescription is only for a new subscription. Change its rules instead. ",
            $"{Recording.Host}:t/Subscriptions/s");
        await Assert.That(fixture.Get("/t/Subscriptions/s").Element("MaxDeliveryCount")).IsEqualTo("10");
        await Assert.That(fixture.Namespaces.GetRule("t", "s", "$Default")!.Filter).IsTypeOf<TrueFilter>();
    }

    // The rows of the table in https://github.com/thomhurst/Route127/issues/36 without a recording. The golden tests have the rest.
    [Test]
    [Arguments("GET", "/t/Subscriptions/x/Rules/r", false, "Entity 'example:Topic:t|x|r' was not found. " + More)]
    [Arguments("GET", "/t/Subscriptions/x/Rules", false, "Entity 'example:Topic:t|x' was not found. " + More)]
    [Arguments("PUT", "/t/Subscriptions/x/Rules/r", false, "Entity 'example:Topic:t|x' was not found. " + More)]
    [Arguments("PUT", "/t/Subscriptions/x/Rules/r", true, "Entity 'example:Topic:t|x' was not found. " + More)]
    [Arguments("DELETE", "/t/Subscriptions/x/Rules/r", false, "Entity 'EXAMPLE:TOPIC:T|X|R' was not found. " + More)]
    [Arguments("PUT", "/x/Subscriptions/s", false, NoTopic)]
    [Arguments("PUT", "/x/Subscriptions/s/Rules/r", false, NoTopic)]
    [Arguments("PUT", "/x/Subscriptions/s/Rules/r", true, NoTopic)]
    [Arguments("PUT", "/q/Subscriptions/s", false, NoTopic)]
    [Arguments("DELETE", "/x/Subscriptions/s/Rules/r", false, "No service is hosted at the specified address. ")]
    public async Task Missing_parent_is_not_found(string method, string path, bool ifMatch, string text)
    {
        var fixture = CreateSubscription();
        fixture.Put("/q", "<QueueDescription />");

        var response = fixture.Send(
            method, path, Encoding.UTF8.GetBytes(Xml.Entry(path.Contains("Rules") ? Rule : Subscription)), ifMatch);

        await AssertError(response, 404, text, text.EndsWith(More) ? "NoSystemTracker" : $"{Recording.Host}:{path[1..]}");
    }

    [Test]
    [Arguments("/x/Subscriptions")]
    [Arguments("/x/Subscriptions/s")]
    [Arguments("/x/Subscriptions/s/Rules")]
    [Arguments("/x/Subscriptions/s/Rules/r")]
    [Arguments("/q/Subscriptions")]
    [Arguments("/t/Subscriptions/s/Subscriptions/s")]
    public async Task Get_below_a_missing_topic_returns_the_feed_of_the_service(string path)
    {
        var fixture = CreateSubscription();
        fixture.Put("/q", "<QueueDescription />");

        var response = fixture.Get(path);

        await Assert.That((response.StatusCode, response.ETag)).IsEqualTo((200, null));
        await Assert.That(response.Element("title")).IsEqualTo("Publicly Listed Services");
    }

    [Test]
    [Arguments("/t/Subscriptions/s", "<SubscriptionDescription>", "SubCode=40000. Bad Request. The body is not valid XML")]
    [Arguments("/t/Subscriptions/s", Rule, "SubCode=40000. Bad Request. The body must be")]
    [Arguments("/t/Subscriptions/s", "<SubscriptionDescription><IsClientAffine>true</IsClientAffine></SubscriptionDescription>", "SubCode=40000. ")]
    [Arguments("/t/Subscriptions/s", "<SubscriptionDescription><ForwardTo>missing</ForwardTo></SubscriptionDescription>", "SubCode=40400. The auto forwarding destination entity doesn't exist. ")]
    [Arguments("/t/Subscriptions/s", "<SubscriptionDescription><MaxDeliveryCount>0</MaxDeliveryCount></SubscriptionDescription>", "The value supplied must be ")]
    [Arguments("/t/Subscriptions/a*", Subscription, "'a*' contains characters that aren't allowed by Service Bus.")]
    [Arguments("/t/Subscriptions/$a", Subscription, "The value supplied must start with a letter or a digit.")]
    [Arguments("/t/Subscriptions/s/Rules/r", Subscription, "SubCode=40000. Bad Request. The body must be")]
    [Arguments("/t/Subscriptions/s/Rules/r", """<RuleDescription><Filter i:type="New" /></RuleDescription>""", "SubCode=40000. Bad Request. The type 'New' of the Filter")]
    [Arguments("/t/Subscriptions/s/Rules/r", """<RuleDescription><Filter i:type="SqlFilter"><SqlExpression>a = = 1</SqlExpression></Filter></RuleDescription>""", "Invalid filter expression at position 4: ")]
    [Arguments("/t/Subscriptions/s/Rules/r", """<RuleDescription><Filter i:type="TrueFilter" /><Action i:type="SqlRuleAction"><SqlExpression>SET</SqlExpression></Action></RuleDescription>""", "Invalid action expression at position 3: ")]
    public async Task Invalid_request_is_refused(string path, string description, string expected)
    {
        var fixture = CreateSubscription(new RuleCompiler());
        if (path.EndsWith("/s", StringComparison.Ordinal))
        {
            fixture.Send("DELETE", path);
        }

        var response = fixture.Put(path, description);

        await Assert.That(response.StatusCode).IsEqualTo(400);
        await Assert.That(response.Element("Detail")).StartsWith(expected);
        await Assert.That(response.Exception).IsNull();
    }

    [Test]
    [Arguments(BrokerErrorCode.QuotaExceeded, 403, "SubCode=40300. detail ")]
    [Arguments(BrokerErrorCode.ServerBusy, 503, "SubCode=50004. detail ")]
    [Arguments(BrokerErrorCode.NotAllowed, 400, "detail ")]
    [Arguments(BrokerErrorCode.InternalError, 500, "SubCode=50000. Internal Server Error. ")]
    public async Task Refusal_of_the_broker_has_its_status(BrokerErrorCode code, int statusCode, string text)
    {
        var fixture = new HandlerFixture(new FakeNamespaceManager { Error = new BrokerError(code, "detail") });

        foreach (var (path, description) in new[] { ("t/Subscriptions/s", Subscription), ("t/Subscriptions/s/Rules/r", Rule) })
        {
            // The fake looks for the subscription of a new rule before it refuses, so the rule is sent as an update.
            await AssertError(fixture.Put("/" + path, description, ifMatch: true), statusCode, text, $"{Recording.Host}:{path}");
            await AssertError(fixture.Send("DELETE", "/" + path), statusCode, text, $"{Recording.Host}:{path}");
        }
    }

    [Test]
    [Arguments("/t/Subscriptions/new", Subscription)]
    [Arguments("/t/Subscriptions/s/Rules/new", Rule)]
    public async Task Of_two_concurrent_creates_one_succeeds(string path, string description)
    {
        for (var round = 0; round < 50; round++)
        {
            var fixture = CreateSubscription();
            using var barrier = new Barrier(2);

            var responses = await Task.WhenAll(
                Task.Factory.StartNew(Create, TaskCreationOptions.LongRunning),
                Task.Factory.StartNew(Create, TaskCreationOptions.LongRunning));

            await Assert.That(string.Join(' ', responses.Select(response => response.StatusCode).Order())).IsEqualTo("201 409");

            AdminHttpResponse Create()
            {
                barrier.SignalAndWait();

                return fixture.Put(path, description);
            }
        }
    }

    [Test]
    public async Task No_input_makes_the_handler_throw_or_fail()
    {
        string[] methods = ["GET", "PUT", "DELETE", "\0"];
        string[] names = ["s", "", "$Default", "%00", "%zz", "%ED%A0%80", "\uD800", "a%2Fb", "%2F", "a%7Cb", " ", new string('a', 5_000)];
        string[] targets =
        [
            "/t/Subscriptions", "//Subscriptions/", "/Subscriptions/Subscriptions", "/t/Subscriptions?$skip=x", "/t/Subscriptions/s/Rules?$top=-1",
            .. names.SelectMany(name => new[]
            {
                $"/{name}/Subscriptions", $"/t/subscriptions/{name}", $"/{name}/Subscriptions/s/rules", $"/t/Subscriptions/{name}/Rules",
                $"/t/Subscriptions/s/Rules/{name}", $"/t/Subscriptions/{name}/Rules/{name}",
            }),
        ];
        byte[][] bodies =
        [
            [], [0xFF, 0xFE], Encoding.UTF8.GetBytes(Xml.Entry(Subscription)), Encoding.UTF8.GetBytes(Xml.Entry(Rule)),
            Encoding.UTF8.GetBytes(Xml.Entry(Rule))[..^20],
        ];
        var fixture = CreateSubscription(new RuleCompiler());
        var failures = new List<string>();

        foreach (var method in methods)
        {
            foreach (var target in targets)
            {
                foreach (var body in bodies)
                {
                    foreach (var ifMatch in new[] { false, true })
                    {
                        var response = fixture.Send(method, target, body, ifMatch);
                        if (response.StatusCode is < 200 or >= 500 || response.Exception is not null)
                        {
                            failures.Add($"{method} {target} {Convert.ToHexString(body)}: {response.Exception}");
                        }
                        else if (response.Body.Length > 0)
                        {
                            _ = response.Element(response.StatusCode < 300 ? "title" : "Detail");
                        }
                    }
                }
            }
        }

        await Assert.That(failures).IsEmpty();
    }

    private static HandlerFixture CreateTopic(IRuleCompiler? compiler = null)
    {
        var fixture = new HandlerFixture(ruleCompiler: compiler);
        fixture.Put("/t", "<TopicDescription />");

        return fixture;
    }

    private static HandlerFixture CreateSubscription(IRuleCompiler? compiler = null)
    {
        var fixture = CreateTopic(compiler);
        fixture.Put("/t/Subscriptions/s", Subscription);

        return fixture;
    }

    private static async Task AssertError(AdminHttpResponse response, int statusCode, string text, string system)
    {
        await Assert.That((response.StatusCode, response.ContentType)).IsEqualTo((statusCode, "application/xml; charset=utf-8"));
        await Assert.That(response.Text()).IsEqualTo(
            $"<Error><Code>{statusCode}</Code><Detail>{text}TrackingId:{HandlerFixture.Id}_G0, SystemTracker:{system}, Timestamp:2026-01-02T03:04:05</Detail></Error>");
    }
}
