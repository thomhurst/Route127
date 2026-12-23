// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs
//   (BasicSubscriptionCrudOperations, BasicRuleCrudOperations, ThrowsIfEntityAlreadyExists, ThrowsIfEntityDoesNotExist)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// Adapted from Azure/azure-sdk-for-java at 42eb155efac0f9c8d36eedc7357862382b5fb71d
//   sdk/servicebus/azure-messaging-servicebus/src/test/java/com/azure/messaging/servicebus/administration/
//   ServiceBusAdministrationAsyncClientIntegrationTest.java (updateSubscriptionWithRule, deleteSubscriptionDoesNotExist,
//   deleteRuleDoesNotExist)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/mgmt_tests/test_mgmt_subscriptions.py (test_mgmt_sub_create_w_fwd_to,
//   test_mgmt_subscription_update_invalid)
//   sdk/servicebus/azure-servicebus/tests/mgmt_tests/test_mgmt_rules.py (test_mgmt_rule_create_duplicate,
//   test_mgmt_rule_update_invalid)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Globalization;
using static Route127.Azure.Admin.Tests.HandlerGoldenTests;

namespace Route127.Azure.Admin.Tests;

/// <summary>Replays recorded requests for subscriptions and rules with a real broker, and compares whole responses.</summary>
public class SubscriptionHandlerGoldenTests
{
    private const string Version = "?api-version=2021-05";
    private const string Get = Version + "&enrich=False";
    private const string GetPage = Get + "&$skip=0&$top=100";

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L342
    [Test]
    public async Task Life_cycle_of_a_subscription_is_as_recorded()
    {
        const string topic = "/basicsubscriptioncrudoperations5872fbc0";
        const string path = topic + "/Subscriptions/0457b029";
        var (fixture, etag) = CreateTopic(topic);

        await AssertRecorded(
            fixture.PutRecorded(path + Version, "net-subscription-create-request"), 201, EntryType, "net-subscription-create", etag);
        await AssertRecorded(fixture.Get(path + Get), 200, EntryType, "net-subscription-get", etag);

        fixture.Clock.Advance(TimeSpan.FromSeconds(1));
        await AssertRecorded(
            fixture.PutRecorded(path + Version, "net-subscription-update-request", ifMatch: true), 200, EntryType,
            "net-subscription-update", etag);
        await AssertRecorded(fixture.Get(path + Get), 200, EntryType, "net-subscription-get-updated", etag);
        await AssertRecorded(fixture.Get(topic + "/Subscriptions" + GetPage), 200, FeedType, "net-subscription-list", etag);

        await AssertDeleted(fixture.Send("DELETE", path + Version), etag);
        await AssertRecorded(fixture.Get(path + Get), 404, ErrorType, "net-subscription-get-missing");

        // The recorded test then deletes the topic.
        fixture.Send("DELETE", topic + Version);
        await AssertRecorded(fixture.Get(path + Get), 200, FeedType, "net-queue-missing");
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L414
    [Test]
    public async Task Life_cycle_of_a_rule_is_as_recorded()
    {
        const string subscription = "/9908142d/Subscriptions/b4a584a0";
        const string rules = subscription + "/Rules/";
        var (fixture, etag) = CreateTopic("/9908142d");
        fixture.Put(
            subscription,
            """<SubscriptionDescription><DefaultRuleDescription><Filter i:type="TrueFilter" /><Name>rule1</Name></DefaultRuleDescription></SubscriptionDescription>""");

        await AssertRecorded(fixture.Get(rules + "rule1" + Get), 200, EntryType, "net-rule-true-get", etag);
        await AssertRecorded(
            fixture.PutRecorded(rules + "rule2" + Version, "net-rule-sql-create-request"), 201, EntryType, "net-rule-sql-create", etag);
        await AssertRecorded(fixture.Get(rules + "rule2" + Get), 200, EntryType, "net-rule-sql-get", etag);
        await AssertRecorded(
            fixture.PutRecorded(rules + "rule3" + Version, "net-rule-correlation-create-request"), 201, EntryType,
            "net-rule-correlation-create", etag);
        await AssertRecorded(fixture.Get(rules + "rule3" + Get), 200, EntryType, "net-rule-correlation-get", etag);

        var list = fixture.Get(subscription + "/rules" + GetPage);
        await Assert.That((list.StatusCode, list.ContentType, list.ETag)).IsEqualTo((200, FeedType, etag));
        await Assert.That(Mask(list.Text()))
            .IsEqualTo(Mask(SubscriptionGoldenTests.WithCapitals(Recording.ReadResponse("net-rule-list"))));

        await AssertRecorded(
            fixture.PutRecorded(rules + "rule3" + Version, "net-rule-correlation-update-request", ifMatch: true), 200, EntryType,
            "net-rule-correlation-update", etag);

        await AssertDeleted(fixture.Send("DELETE", rules + "rule1" + Version), etag);
        await AssertRecorded(fixture.Get(rules + "rule1" + Get), 404, ErrorType, "net-rule-get-missing");
    }

    // https://github.com/Azure/azure-sdk-for-java/blob/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/servicebus/azure-messaging-servicebus/src/test/java/com/azure/messaging/servicebus/administration/ServiceBusAdministrationAsyncClientIntegrationTest.java#L1067
    [Test]
    public async Task Update_of_a_subscription_keeps_its_first_rule_as_recorded()
    {
        const string path = "/topic-0/subscriptions/sub294530";
        var (fixture, etag) = CreateTopic("/topic-0");

        var create = fixture.PutRecorded(path + Version, "java-subscription-with-rule-create-request");
        var update = fixture.Put(
            path, "<SubscriptionDescription><MaxDeliveryCount>9</MaxDeliveryCount></SubscriptionDescription>", ifMatch: true);

        await Assert.That((create.StatusCode, update.StatusCode)).IsEqualTo((201, 200));
        await Assert.That(create.Text()).DoesNotContain("Rule");
        await AssertRecorded(
            fixture.Get($"{path}/rules/rule16123?enrich=true&api-version=2021-05"), 200, EntryType,
            "java-subscription-with-rule-get-rule", etag);
        await Assert.That(fixture.Get(path + "/rules/$Default").StatusCode).IsEqualTo(404);
    }

    [Test]
    public async Task Subscription_with_forwarding_is_as_recorded()
    {
        const string path = "/iweidkforward/subscriptions/kdosakoforward";
        var (fixture, etag) = CreateTopic("/iweidkforward");

        // The recorded subscription forwards to this queue.
        fixture.Put("/dkfthj", "<QueueDescription />");

        await AssertRecorded(
            fixture.PutRecorded(path + Version, "python-subscription-forwarding-create-request"), 201, EntryType,
            "python-subscription-forwarding-create", etag);
        await AssertRecorded(
            fixture.Get($"{path}?enrich=false&api-version=2021-05"), 200, EntryType, "python-subscription-forwarding-get", etag);
    }

    // The .NET, Python and Java SDK tests about missing and existing entities. Recordings/README.md names them.
    [Test]
    [Arguments("PUT", "/b52b1bbb/Subscriptions/8805951a", false, 409, "net-subscription-create-conflict")]
    [Arguments("PUT", "/NonExistingTopic/Subscriptions/NonExistingPath", true, 404, "net-subscription-update-missing-topic")]
    [Arguments("DELETE", "/NonExistingTopic/Subscriptions/NonExistingPath", false, 404, "net-subscription-delete-missing-topic")]
    [Arguments("PUT", "/dfjfj/subscriptions/iewdm", true, 404, "python-subscription-update-missing")]
    [Arguments("DELETE", "/topic97746/subscriptions/4b7e93a", false, 404, "java-subscription-delete-missing")]
    public async Task Refusal_about_a_subscription_is_as_recorded(
        string method, string path, bool ifMatch, int statusCode, string recording)
    {
        var fixture = CreateSubscriptions();

        var response = fixture.Send(method, path + Version, Description("<SubscriptionDescription />"), ifMatch);

        await AssertRecorded(response, statusCode, ErrorType, recording);
    }

    [Test]
    [Arguments("PUT", "/dqkodq/subscriptions/kkaqo/rules/rule", false, 409, "python-rule-create-conflict")]
    [Arguments("PUT", "/fjrui/subscriptions/eqkovc/rules/iewdm", true, 404, "python-rule-update-missing")]
    public async Task Refusal_about_a_rule_is_as_recorded(string method, string path, bool ifMatch, int statusCode, string recording)
    {
        var response = CreateSubscriptions().Send(method, path + Version, Description(Rule), ifMatch);

        await AssertRecorded(response, statusCode, ErrorType, recording);
    }

    // The service names the topic as the system in these. Route127 names the host and path, or no system.
    [Test]
    [Arguments("PUT", "/dfjfj/subscriptions/", "<SubscriptionDescription />", 400, "python-subscription-update-no-name")]
    [Arguments("PUT", "/dfjfj/subscriptions/dfjfj", "<SubscriptionDescription><LockDuration>P25D</LockDuration></SubscriptionDescription>", 400, "python-subscription-update-lock-too-long")]
    [Arguments("PUT", "/fjrui/subscriptions/eqkovc/rules/", Rule, 400, "python-rule-update-no-name")]
    [Arguments("DELETE", "/topic-13/subscriptions/subscription/rules/rule-76231", "", 404, "java-rule-delete-missing")]
    public async Task Refusal_is_as_recorded_apart_from_the_system(
        string method, string path, string description, int statusCode, string recording)
    {
        var response = CreateSubscriptions().Send(method, path + Version, Description(description), ifMatch: true);

        await Assert.That((response.StatusCode, response.ContentType)).IsEqualTo((statusCode, ErrorType));
        await Assert.That(MaskTracker(Mask(response.Text()))).IsEqualTo(MaskTracker(Mask(Recording.ReadResponse(recording))));
    }

    private const string Rule = """<RuleDescription><Filter i:type="TrueFilter" /></RuleDescription>""";

    private static byte[] Description(string xml) => System.Text.Encoding.UTF8.GetBytes(Xml.Entry(xml));

    /// <summary>Returns a handler with what existed when the refusals were recorded.</summary>
    private static HandlerFixture CreateSubscriptions()
    {
        var fixture = new HandlerFixture();
        foreach (var name in new[] { "b52b1bbb", "dfjfj", "topic97746", "dqkodq", "fjrui", "topic-13" })
        {
            fixture.Put("/" + name, "<TopicDescription />");
        }

        foreach (var path in new[] { "b52b1bbb/8805951a", "dfjfj/dfjfj", "dqkodq/kkaqo", "fjrui/eqkovc", "topic-13/subscription" })
        {
            fixture.Put("/" + path.Replace("/", "/subscriptions/"), "<SubscriptionDescription />");
        }

        fixture.Put("/dqkodq/subscriptions/kkaqo/rules/rule", Rule);

        return fixture;
    }

    /// <summary>Creates a topic. A second later nothing below it has the same times, so an <c>ETag</c> of the topic is certain.</summary>
    private static (HandlerFixture Fixture, string ETag) CreateTopic(string path)
    {
        var fixture = new HandlerFixture();
        fixture.Put(path, "<TopicDescription />");
        var etag = fixture.Clock.GetUtcNow().UtcTicks.ToString(CultureInfo.InvariantCulture);
        fixture.Clock.Advance(TimeSpan.FromSeconds(1));

        return (fixture, etag);
    }

    private static async Task AssertRecorded(
        AdminHttpResponse response, int statusCode, string contentType, string recording, string? etag = null)
    {
        await HandlerGoldenTests.AssertRecorded(response, statusCode, contentType, recording);
        await Assert.That(response.ETag).IsEqualTo(etag);
    }

    private static async Task AssertDeleted(AdminHttpResponse response, string etag) =>
        await Assert.That((response.StatusCode, response.ContentType, response.ETag, response.Body.Length))
            .IsEqualTo((200, null, etag, 0));
}
