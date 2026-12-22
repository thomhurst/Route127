using System.Text;
using Route127.Azure.Broker;
using Route127.Testing;

namespace Route127.Azure.Admin.Tests;

public class HandlerTests
{
    private const string More = "To know more visit https://aka.ms/sbResourceMgrExceptions. . ";

    [Test]
    [Arguments("/a/b", "/a%2Fb")]
    [Arguments("/a%2fb", "/A/B")]
    public async Task Name_with_a_slash_can_be_sent_plainly_or_encoded(string create, string get)
    {
        var fixture = new HandlerFixture();

        var created = fixture.Put(create, "<QueueDescription />");
        var found = fixture.Get(get + "?x=%2F");

        await Assert.That(created.StatusCode).IsEqualTo(201);
        await Assert.That(created.Element("id")).IsEqualTo($"https://{Recording.Host}/a/b");
        await Assert.That(found.Element("title")).IsEqualTo("a/b");
        await Assert.That(found.Element("id")).IsEqualTo($"https://{Recording.Host}{get.Replace("%2F", "/")}?x=%2F");
        await Assert.That(fixture.Send("DELETE", get).StatusCode).IsEqualTo(200);
    }

    [Test]
    public async Task Path_is_decoded_only_once()
    {
        var fixture = new HandlerFixture();

        await Assert.That(fixture.Put("/a%252Fb", "<QueueDescription />").Element("title")).IsEqualTo("a%2Fb");
        await Assert.That(fixture.Namespaces.GetQueue("a/b")).IsNull();
        await Assert.That(fixture.Get("/a%252Fb").Element("title")).IsEqualTo("a%2Fb");
    }

    [Test]
    [Arguments("/$NAMESPACEINFO")]
    [Arguments("/%24NamespaceInfo")]
    public async Task Fixed_path_has_no_case(string target) =>
        await Assert.That(new HandlerFixture().Get(target).Element("NamespaceType")).IsEqualTo("Messaging");

    [Test]
    public async Task Namespace_was_created_when_the_handler_was()
    {
        var fixture = new HandlerFixture();
        fixture.Clock.Advance(TimeSpan.FromHours(1));

        var response = fixture.Get("/$namespaceinfo");

        await Assert.That(response.Element("CreatedTime")).IsEqualTo("2026-01-02T03:04:05.678Z");
        await Assert.That(response.Element("updated")).IsEqualTo("2026-01-02T04:04:05Z");
    }

    [Test]
    [Arguments("/")]
    [Arguments("/missing")]
    [Arguments("/missing/")]
    [Arguments("//")]
    [Arguments("/a%00b")]
    public async Task Get_of_a_missing_name_returns_the_feed_of_the_service(string target)
    {
        var response = new HandlerFixture().Get(target);

        await Assert.That(response.StatusCode).IsEqualTo(200);
        await Assert.That(response.Element("title")).IsEqualTo("Publicly Listed Services");
        await Assert.That(response.Element("id")).IsEqualTo($"uuid:{HandlerFixture.Id};id=1");
    }

    [Test]
    [Arguments("?api-version=2017-04", false)]
    [Arguments("?api-version=2021-05", true)]
    [Arguments("?api-version=2024-05", true)]
    [Arguments("?API-Version=2017%2D04", false)]
    [Arguments("?api-version=1999-01", true)]
    [Arguments("", true)]
    public async Task Version_decides_about_the_message_size(string query, bool expected)
    {
        var fixture = new HandlerFixture();

        var response = fixture.Put("/q" + query, "<QueueDescription />");

        await Assert.That(response.Text().Contains("<MaxMessageSizeInKilobytes>")).IsEqualTo(expected);
    }

    // Everything that a client can change, for a queue and a topic.
    [Test]
    [Arguments("<QueueDescription><LockDuration>PT31S</LockDuration></QueueDescription>", "LockDuration", "PT31S")]
    [Arguments("<QueueDescription><UserMetadata>a &lt; b</UserMetadata></QueueDescription>", "UserMetadata", "a < b")]
    [Arguments("<QueueDescription><Status>SendDisabled</Status></QueueDescription>", "Status", "SendDisabled")]
    [Arguments("<QueueDescription><ForwardTo>q</ForwardTo></QueueDescription>", "ForwardTo", $"sb://{Recording.Host}/q")]
    [Arguments("<TopicDescription><MaxSizeInMegabytes>2048</MaxSizeInMegabytes></TopicDescription>", "MaxSizeInMegabytes", "2048")]
    [Arguments("<TopicDescription><AutoDeleteOnIdle>PT7M</AutoDeleteOnIdle></TopicDescription>", "AutoDeleteOnIdle", "PT7M")]
    public async Task Setting_of_an_update_is_in_the_next_get(string description, string element, string expected)
    {
        var fixture = new HandlerFixture();
        fixture.Put("/q", description.Contains("Queue") ? "<QueueDescription />" : "<TopicDescription />");

        var update = fixture.Put("/q", description, ifMatch: true);

        await Assert.That(update.StatusCode).IsEqualTo(200);
        await Assert.That(update.Element(element)).IsEqualTo(expected);
        await Assert.That(fixture.Get("/q").Element(element)).IsEqualTo(expected);
    }

    [Test]
    public async Task Update_with_the_other_kind_finds_nothing_and_changes_nothing()
    {
        var fixture = new HandlerFixture();
        fixture.Put("/queue", "<QueueDescription />");
        fixture.Put("/topic", "<TopicDescription />");

        await AssertError(
            fixture.Put("/queue", "<TopicDescription />", ifMatch: true), 404,
            $"SubCode=40400. Not Found. The Operation doesn't exist. {More}", "queue");
        await AssertError(
            fixture.Put("/topic", "<QueueDescription />", ifMatch: true), 404,
            $"SubCode=40400. Not Found. The Operation doesn't exist. {More}", "topic");
        await AssertError(
            fixture.Put("/topic", "<QueueDescription />"), 409,
            $"SubCode=40900. Conflict. You're requesting an operation that isn't allowed in the resource's current state. {More}",
            "topic");
    }

    [Test]
    public async Task Of_two_concurrent_creates_one_succeeds()
    {
        for (var round = 0; round < 50; round++)
        {
            var fixture = new HandlerFixture();
            using var barrier = new Barrier(2);

            var responses = await Task.WhenAll(
                Task.Factory.StartNew(() => Create("<QueueDescription />"), TaskCreationOptions.LongRunning),
                Task.Factory.StartNew(() => Create("<TopicDescription />"), TaskCreationOptions.LongRunning));

            await Assert.That(string.Join(' ', responses.Select(response => response.StatusCode).Order())).IsEqualTo("201 409");

            AdminHttpResponse Create(string description)
            {
                barrier.SignalAndWait();

                return fixture.Put("/name", description);
            }
        }
    }

    // The service puts a Resource Manager path in this text:
    // python/sdk/servicebus/azure-servicebus/tests/recordings/mgmt_tests/test_mgmt_queues.pyTestServiceBusAdministrationClientQueuetest_mgmt_queue_create_with_invalid_name.json
    [Test]
    [Arguments("QueueDescription", "queues", false)]
    [Arguments("TopicDescription", "topics", true)]
    public async Task Put_without_a_name_is_refused(string description, string collection, bool ifMatch)
    {
        var response = new HandlerFixture().Put("/?api-version=2021-05", $"<{description} />", ifMatch);

        await Assert.That(response.StatusCode).IsEqualTo(401);
        await Assert.That(response.Element("Detail")).IsEqualTo(
            $"Generic: Provided resource identifier '/{collection}/' is invalid. TrackingId:{HandlerFixture.Id}_G0, SystemTracker:NoSystemTracker, Timestamp:2026-01-02T03:04:05");
    }

    [Test]
    [Arguments("POST", "/q")]
    [Arguments("get", "/q")]
    [Arguments("", "/q")]
    [Arguments("DELETE", "/$namespaceinfo")]
    [Arguments("PUT", "/$Resources/queues")]
    [Arguments("GET", "/$Resources/other")]
    [Arguments("GET", "/$unknown")]
    [Arguments("GET", "/health")]
    [Arguments("PUT", "/Health")]
    [Arguments("DELETE", "/health")]
    [Arguments("GET", "/.route127/state")]
    [Arguments("GET", "/q/$deadletterqueue")]
    [Arguments("DELETE", "/q/$DeadLetterQueue")]
    [Arguments("PUT", "/t/subscriptions")]
    [Arguments("DELETE", "/t/Subscriptions/s/Rules")]
    [Arguments("POST", "/t/Subscriptions/s")]
    [Arguments("get", "/t/Subscriptions/s/Rules/r")]
    [Arguments("PUT", "/t/Subscriptions/")]
    [Arguments("PUT", "/t/Subscriptions/s/Rules/")]
    [Arguments("GET", "/t/Subscriptions//Rules")]
    [Arguments("GET", "/t/Subscriptions/s/other")]
    [Arguments("GET", "/t/Subscriptions/s/other/r")]
    [Arguments("GET", "/t/Subscriptions/s/$DeadLetterQueue")]
    [Arguments("GET", "/t/$x/Subscriptions/s")]
    [Arguments("GET", "/$Resources/Subscriptions")]
    [Arguments("GET", "//Subscriptions")]
    public async Task Unknown_path_or_method_is_refused(string method, string target)
    {
        var fixture = new HandlerFixture();
        fixture.Put("/q", "<QueueDescription />");

        var response = fixture.Send(method, target, Encoding.UTF8.GetBytes(Xml.Entry("<QueueDescription />")));

        await AssertError(response, 400, $"The specified HTTP verb ({method}) is not valid. {More}", target[1..]);
    }

    [Test]
    [Arguments("<QueueDescription><LockDuration>PT6M</LockDuration></QueueDescription>", "SubCode=40000. The supplied lock time exceeds")]
    [Arguments("<QueueDescription><EnablePartitioning>true</EnablePartitioning></QueueDescription>", "SubCode=40000. Partitioned entities are not supported")]
    [Arguments("<QueueDescription><MaxDeliveryCount>many</MaxDeliveryCount></QueueDescription>", "SubCode=40000. Bad Request. The value of MaxDeliveryCount")]
    [Arguments("<Other />", "SubCode=40000. Bad Request. The body must be")]
    [Arguments("<QueueDescription>", "SubCode=40000. Bad Request. The body is not valid XML")]
    [Arguments("<QueueDescription><ForwardTo>//</ForwardTo></QueueDescription>", "SubCode=40000. ")]
    public async Task Invalid_description_is_refused(string description, string expected)
    {
        var response = new HandlerFixture().Put("/q", description);

        await Assert.That(response.StatusCode).IsEqualTo(400);
        await Assert.That(response.Element("Detail")).StartsWith(expected);
        await Assert.That(response.Exception).IsNull();
    }

    // The text is the one of
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-resource-manager-exceptions#error-bad-request
    [Test]
    [Arguments("ForwardTo")]
    [Arguments("ForwardDeadLetteredMessagesTo")]
    public async Task Missing_forwarding_target_has_its_own_sub_code(string property)
    {
        var description = $"<QueueDescription><{property}>missing</{property}></QueueDescription>";
        var expected = $"SubCode=40400. The auto forwarding destination entity doesn't exist. {More}";
        var fixture = new HandlerFixture();
        fixture.Put("/existing", "<QueueDescription />");

        await AssertError(fixture.Put("/new", description), 400, expected, "new");
        await AssertError(fixture.Put("/existing", description, ifMatch: true), 400, expected, "existing");
        await Assert.That(fixture.Namespaces.GetQueue("new")).IsNull();
    }

    [Test]
    public async Task Update_of_a_missing_queue_is_not_found_even_when_its_forwarding_target_is_missing()
    {
        var response = new HandlerFixture().Put(
            "/q", "<QueueDescription><ForwardTo>missing</ForwardTo></QueueDescription>", ifMatch: true);

        await AssertError(response, 404, $"SubCode=40400. Not Found. The Operation doesn't exist. {More}", "q");
    }

    [Test]
    [Arguments(BrokerErrorCode.QuotaExceeded, 403, "SubCode=40300. detail ")]
    [Arguments(BrokerErrorCode.ServerBusy, 503, "SubCode=50004. detail ")]
    [Arguments(BrokerErrorCode.NotAllowed, 400, "SubCode=40000. detail ")]
    [Arguments(BrokerErrorCode.InternalError, 500, "SubCode=50000. Internal Server Error. ")]
    public async Task Refusal_of_the_broker_has_its_status(BrokerErrorCode code, int statusCode, string text)
    {
        var fixture = new HandlerFixture(new FakeNamespaceManager { Error = new BrokerError(code, "detail") });

        await AssertError(fixture.Put("/q", "<QueueDescription />"), statusCode, text, "q");
        await AssertError(fixture.Put("/q", "<TopicDescription />", ifMatch: true), statusCode, text, "q");
        await AssertError(fixture.Send("DELETE", "/q"), statusCode, text, "q");
    }

    // The fake stores a description without values, and writing it fails after the first part of the entry.
    [Test]
    public async Task Failure_gives_a_complete_error_and_the_exception_only_to_the_server()
    {
        var fixture = new HandlerFixture(new FakeNamespaceManager());

        var response = fixture.Put("/q", "<QueueDescription />");

        await AssertError(response, 500, "SubCode=50000. Internal Server Error. ", "q");
        await Assert.That(response.Exception).IsTypeOf<ArgumentException>();
        await Assert.That(response.ETag).IsNull();
    }

    [Test]
    public async Task No_input_makes_the_handler_throw_or_fail()
    {
        string[] methods = ["GET", "PUT", "DELETE", "\0", "\uD800"];
        string[] targets =
        [
            "", "*", "q", "http://host/q", "/%", "/%zz", "/%C3", "/%ED%A0%80", "/%00", "/\uD800", "/a?", "/?&&=&=x&$skip", "/%2F",
            "/%2E%2E/a", "/a//b", "/a/$x/b", "/$", "/" + new string('a', 10_000), "/$Resources/queues?$skip=%00&$top=\uD800",
            "/$Resources/queues?api-version=%zz",
        ];
        byte[][] bodies =
        [
            [], [0], [0xFF, 0xFE], [0xFE, 0xFF, 0], [0xEF, 0xBB, 0xBF],
            Encoding.UTF8.GetBytes(Xml.Entry("<QueueDescription />")),
            Encoding.UTF8.GetBytes(Xml.Entry("<TopicDescription />"))[..^20],
            Encoding.Unicode.GetPreamble().Concat(Encoding.Unicode.GetBytes(Xml.Entry("<QueueDescription />"))).ToArray(),
            .. new[] { "utf-7", "utf-16", "ibm850", "nonsense", "" }
                .Select(encoding => Encoding.UTF8.GetBytes($"<?xml version=\"1.0\" encoding=\"{encoding}\"?>{Xml.Entry("<QueueDescription />")}")),
        ];
        var fixture = new HandlerFixture();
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

    private static async Task AssertError(AdminHttpResponse response, int statusCode, string text, string path)
    {
        await Assert.That((response.StatusCode, response.ContentType)).IsEqualTo((statusCode, "application/xml; charset=utf-8"));
        await Assert.That(response.Text()).IsEqualTo(
            $"<Error><Code>{statusCode}</Code><Detail>{text}TrackingId:{HandlerFixture.Id}_G0, SystemTracker:{Recording.Host}:{path}, Timestamp:2026-01-02T03:04:05</Detail></Error>");
    }
}
