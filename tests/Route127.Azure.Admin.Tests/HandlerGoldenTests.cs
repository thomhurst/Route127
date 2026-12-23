// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs
//   (BasicQueueCrudOperations, BasicTopicCrudOperations, GetNamespaceProperties, ThrowsIfEntityAlreadyExists,
//   ThrowsIfEntityDoesNotExist, ThrowsWhenAttemptingToUseDeadLetterPathOnQueueMethods)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/mgmt_tests/test_mgmt_queues.py (test_mgmt_queue_basic_v2017_04,
//   test_mgmt_queue_list_with_special_chars, test_mgmt_queue_update_success)
//   sdk/servicebus/azure-servicebus/tests/mgmt_tests/test_mgmt_topics.py (test_mgmt_topic_basic_v2017_04)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Globalization;
using System.Text.RegularExpressions;

namespace Route127.Azure.Admin.Tests;

/// <summary>Replays recorded requests in order, with a real broker, and compares whole responses.</summary>
public class HandlerGoldenTests
{
    internal const string EntryType = "application/atom+xml; type=entry; charset=utf-8";
    internal const string FeedType = "application/atom+xml; type=feed; charset=utf-8";
    internal const string ErrorType = "application/xml; charset=utf-8";
    private const string Version = "?api-version=2021-05";

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L98
    // and the same for topics at line 229.
    [Test]
    [Arguments("queue", "/basicqueuecrudoperationsdec62f06")]
    [Arguments("topic", "/basictopiccrudoperations8c8944e9")]
    public async Task Life_cycle_is_as_recorded(string kind, string path)
    {
        var fixture = new HandlerFixture();

        var create = fixture.PutRecorded(path + Version, $"net-{kind}-create-request");
        await AssertRecorded(create, 201, EntryType, $"net-{kind}-create");
        await Assert.That(create.ETag).IsNull();

        var get = fixture.Get($"{path}{Version}&enrich=False");
        await AssertRecorded(get, 200, EntryType, $"net-{kind}-get");
        await Assert.That(get.ETag).IsEqualTo(ReadETag(get));

        fixture.Clock.Advance(TimeSpan.FromSeconds(1));
        var update = fixture.PutRecorded(path + Version, $"net-{kind}-update-request", ifMatch: true);

        // The service repeats only the elements of the request, and this one is not among them.
        await Assert.That(Mask(Recording.Without(update.Text(), "EntityAvailabilityStatus")))
            .IsEqualTo(Mask(Recording.ReadResponse($"net-{kind}-update")));
        await Assert.That((update.StatusCode, update.ContentType, update.ETag)).IsEqualTo((200, EntryType, get.ETag));

        var updated = fixture.Get($"{path}{Version}&enrich=False");
        await AssertRecorded(updated, 200, EntryType, $"net-{kind}-get-updated");
        await Assert.That(updated.ETag).IsEqualTo(ReadETag(updated)).And.IsNotEqualTo(get.ETag);

        var list = fixture.Get($"/$Resources/{kind}s{Version}&enrich=False&$skip=0&$top=100");
        await AssertRecorded(list, 200, FeedType, $"net-{kind}-list");
        await Assert.That(list.ETag).IsNull();

        var delete = fixture.Send("DELETE", path + Version);
        await Assert.That((delete.StatusCode, delete.ContentType, delete.ETag, delete.Body.Length))
            .IsEqualTo((200, null, updated.ETag, 0));

        // The recorded topic is missing in the same way.
        var missing = fixture.Get($"{path}{Version}&enrich=False");
        await AssertRecorded(missing, 200, FeedType, "net-queue-missing");
        await Assert.That(missing.ETag).IsNull();
    }

    [Test]
    public async Task Namespace_information_is_as_recorded()
    {
        var response = new HandlerFixture().Get($"/$namespaceinfo{Version}&enrich=False");

        await AssertRecorded(response, 200, EntryType, "net-namespace");
        await Assert.That(response.ETag).IsNull();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L825
    [Test]
    [Arguments("queue", "/593d1667")]
    [Arguments("topic", "/b52b1bbb")]
    public async Task Create_of_an_existing_entity_is_refused_as_recorded(string kind, string path)
    {
        var fixture = new HandlerFixture();
        fixture.PutRecorded(path + Version, $"net-{kind}-create-request");

        var response = fixture.PutRecorded(path + Version, $"net-{kind}-create-request");

        await AssertRecorded(response, 409, ErrorType, $"net-{kind}-create-conflict");
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L744
    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    public async Task Update_and_delete_of_a_missing_entity_are_refused_as_recorded(string kind)
    {
        var fixture = new HandlerFixture();

        var update = fixture.PutRecorded($"/NonExistingPath{Version}", $"net-{kind}-update-missing-request", ifMatch: true);
        var delete = fixture.Send("DELETE", $"/NonExistingPath{Version}");

        await AssertRecorded(update, 404, ErrorType, $"net-{kind}-update-missing");
        await AssertRecorded(delete, 404, ErrorType, "net-delete-missing");
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L1036
    [Test]
    public async Task Get_of_a_dead_letter_path_is_refused_as_recorded()
    {
        const string Name = "throwswhenattemptingtousedeadletterpathonqueuemethods3a185ebb";
        var fixture = new HandlerFixture();
        fixture.PutRecorded($"/{Name}{Version}", "net-queue-create-request");

        var response = fixture.Get($"/{Name}/$DeadLetterQueue{Version}&enrich=False");

        // The service has another system tracker here. Route127 always uses the host and the path.
        await Assert.That((response.StatusCode, response.ContentType)).IsEqualTo((400, ErrorType));
        await Assert.That(MaskTracker(Mask(response.Text())))
            .IsEqualTo(MaskTracker(Mask(Recording.ReadResponse("net-queue-get-dead-letter"))));
    }

    [Test]
    public async Task Requests_of_version_2017_04_are_answered_as_recorded()
    {
        const string Old = "api-version=2017-04";
        var fixture = new HandlerFixture();

        await AssertRecorded(
            fixture.Get($"/$Resources/queues?$skip=0&$top=100&{Old}"), 200, FeedType, "python-queue-list-empty");
        await AssertRecorded(
            fixture.PutRecorded($"/test_queue?{Old}", "python-queue-2017-create-request"), 201, EntryType,
            "python-queue-2017-create");
        await AssertRecorded(
            fixture.PutRecorded($"/topic_can_not_be_created?{Old}", "python-topic-2017-unsupported-request"), 400, ErrorType,
            "python-topic-2017-unsupported");

        fixture.Put($"/test_topic?{Old}", "<TopicDescription />");
        await AssertRecorded(fixture.Get($"/test_topic?enrich=false&{Old}"), 200, EntryType, "python-topic-2017-get");
    }

    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/mgmt_tests/test_mgmt_queues.py#L496
    [Test]
    public async Task Update_from_Python_that_forwards_to_itself_is_as_recorded()
    {
        var fixture = new HandlerFixture();
        fixture.Put($"/fjrui{Version}", "<QueueDescription />");

        var update = fixture.PutRecorded($"/fjrui{Version}", "python-queue-update-request", ifMatch: true);
        var get = fixture.Get("/fjrui?enrich=false&api-version=2021-05");

        // Python sends read-only elements back, and the service repeats those too.
        var expected = Recording.Without(
            Recording.ReadResponse("python-queue-update"), "SizeInBytes", "MessageCount", "CreatedAt", "AccessedAt", "CountDetails");
        await Assert.That(Mask(update.Text())).IsEqualTo(Mask(GoldenTests.InUsualOrder(GoldenTests.WithoutExpress(expected))));
        await Assert.That(Mask(get.Text())).IsEqualTo(Mask(GoldenTests.InUsualOrder(
            GoldenTests.WithoutExpress(Recording.ReadResponse("python-queue-get-forwarding")))));
    }

    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/mgmt_tests/test_mgmt_queues.py#L42-L143
    [Test]
    public async Task List_with_a_slash_in_a_name_is_as_recorded()
    {
        var fixture = new HandlerFixture();
        fixture.Put($"/txt%2F.-_123{Version}", "<QueueDescription />");

        var response = fixture.Get("/$Resources/queues?$skip=0&$top=100&api-version=2021-05");

        await AssertRecorded(response, 200, FeedType, "python-queue-list-special-name");
    }

    internal static async Task AssertRecorded(AdminHttpResponse response, int statusCode, string contentType, string recording)
    {
        await Assert.That((response.StatusCode, response.ContentType)).IsEqualTo((statusCode, contentType));
        await Assert.That(Mask(response.Text()))
            .IsEqualTo(Mask(GoldenTests.WithKnownAvailability(Recording.ReadResponse(recording))));
    }

    /// <summary>
    /// Replaces times and ids. A time that means "never" stays, and so does a final <c>Z</c>. The number of decimal places does
    /// not: <see cref="GoldenTests"/> and <see cref="SubscriptionGoldenTests"/> compare it.
    /// </summary>
    internal static string Mask(string xml)
    {
        xml = Regex.Replace(xml, @"(?!0001)\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,7})?(Z?)", "TIME$2");
        xml = Regex.Replace(xml, @"TrackingId:[0-9a-f-]{36}(_[GB]\d+)+", "TrackingId:ID");

        return Regex.Replace(xml, @"uuid:[0-9a-f-]{36};id=\d+", "uuid:ID");
    }

    internal static string MaskTracker(string xml) => Regex.Replace(xml, "SystemTracker:[^,]*", "SystemTracker:ANY");

    private static string ReadETag(AdminHttpResponse response) =>
        Recording.ReadTime(response.Text(), "UpdatedAt").UtcTicks.ToString(CultureInfo.InvariantCulture);
}
