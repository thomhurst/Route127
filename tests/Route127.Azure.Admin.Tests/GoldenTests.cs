using System.Text.RegularExpressions;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin.Tests;

/// <summary>Compares what is written with recorded responses of the service, as text.</summary>
public class GoldenTests
{
    private const string QueueName = "basicqueuecrudoperationsdec62f06";
    private const string TopicName = "basictopiccrudoperations8c8944e9";

    [Test]
    [Arguments("create", "net-queue-create", "", EntryForm.Create)]
    [Arguments("create", "net-queue-get", "&enrich=False", EntryForm.Get)]
    [Arguments("update", "net-queue-get-updated", "&enrich=False", EntryForm.Get)]
    public async Task Queue_entry_is_as_recorded(string request, string response, string query, EntryForm form)
    {
        var queue = ReadRequest<QueueDescription>($"net-queue-{request}-request", QueueName) with { MaxMessageSizeInKilobytes = 256 };

        var actual = Xml.Write(output => EntityXml.WriteEntry(
            output, Recording.Request($"/{QueueName}?api-version=2021-05{query}"), queue, Recording.ReadRuntime(response), form));

        await Assert.That(actual).IsEqualTo(WithKnownAvailability(Recording.ReadResponse(response)));
    }

    [Test]
    [Arguments("create", "net-topic-create", "", EntryForm.Create)]
    [Arguments("create", "net-topic-get", "&enrich=False", EntryForm.Get)]
    [Arguments("update", "net-topic-get-updated", "&enrich=False", EntryForm.Get)]
    public async Task Topic_entry_is_as_recorded(string request, string response, string query, EntryForm form)
    {
        var topic = ReadRequest<TopicDescription>($"net-topic-{request}-request", TopicName) with { MaxMessageSizeInKilobytes = 256 };

        var actual = Xml.Write(output => EntityXml.WriteEntry(
            output, Recording.Request($"/{TopicName}?api-version=2021-05{query}"), topic, Recording.ReadRuntime(response), form));

        await Assert.That(actual).IsEqualTo(WithKnownAvailability(Recording.ReadResponse(response)));
    }

    // The service repeats only the elements of the request in the response to an update. Route127 writes every setting.
    [Test]
    public async Task Queue_update_is_as_recorded_apart_from_elements_that_were_not_sent()
    {
        var queue = ReadRequest<QueueDescription>("net-queue-update-request", QueueName);
        var expected = Recording.ReadResponse("net-queue-update");

        var actual = Xml.Write(output => EntityXml.WriteEntry(
            output, Recording.Request($"/{QueueName}?api-version=2021-05"), queue, RuntimeOfUpdate(expected), EntryForm.Update));

        await Assert.That(Recording.Without(actual, "EntityAvailabilityStatus")).IsEqualTo(expected);
    }

    [Test]
    public async Task Topic_update_is_as_recorded_apart_from_elements_that_were_not_sent()
    {
        var topic = ReadRequest<TopicDescription>("net-topic-update-request", TopicName);
        var expected = Recording.ReadResponse("net-topic-update");

        var actual = Xml.Write(output => EntityXml.WriteEntry(
            output, Recording.Request($"/{TopicName}?api-version=2021-05"), topic, RuntimeOfUpdate(expected), EntryForm.Update));

        await Assert.That(Recording.Without(actual, "EntityAvailabilityStatus")).IsEqualTo(expected);
    }

    // Python sends back the read-only elements that it got, and the service repeats those too.
    [Test]
    public async Task Queue_update_from_Python_is_as_recorded_apart_from_read_only_elements()
    {
        var queue = ReadRequest<QueueDescription>("python-queue-update-request", "fjrui");
        var recorded = Recording.ReadResponse("python-queue-update");
        var expected = Recording.Without(recorded, "SizeInBytes", "MessageCount", "CreatedAt", "AccessedAt", "CountDetails");

        var actual = Xml.Write(output => EntityXml.WriteEntry(
            output, Recording.Request("/fjrui?api-version=2021-05"), queue, RuntimeOfUpdate(recorded), EntryForm.Update));

        await Assert.That(actual).IsEqualTo(InUsualOrder(WithoutExpress(expected)));
    }

    [Test]
    public async Task Queue_with_forwarding_is_as_recorded()
    {
        var queue = ReadRequest<QueueDescription>("python-queue-update-request", "fjrui");

        var actual = Xml.Write(output => EntityXml.WriteEntry(
            output, Recording.Request("/fjrui?enrich=false&api-version=2021-05"), queue,
            Recording.ReadRuntime("python-queue-get-forwarding"), EntryForm.Get));

        await Assert.That(actual).IsEqualTo(InUsualOrder(WithoutExpress(Recording.ReadResponse("python-queue-get-forwarding"))));
    }

    [Test]
    public async Task Entries_of_version_2017_04_are_as_recorded()
    {
        var queue = Xml.Write(output => EntityXml.WriteEntry(
            output, Recording.Request("/test_queue?api-version=2017-04", AdminApiVersion.V2017_04),
            Xml.Queue with { Name = "test_queue" }, Recording.ReadRuntime("python-queue-2017-create"), EntryForm.Create));
        var topic = Xml.Write(output => EntityXml.WriteEntry(
            output, Recording.Request("/test_topic?enrich=false&api-version=2017-04", AdminApiVersion.V2017_04),
            Xml.Topic with { Name = "test_topic" }, Recording.ReadRuntime("python-topic-2017-get"), EntryForm.Get));

        await Assert.That(queue).IsEqualTo(Recording.ReadResponse("python-queue-2017-create"));
        await Assert.That(topic).IsEqualTo(Recording.ReadResponse("python-topic-2017-get"));
    }

    [Test]
    public async Task List_of_queues_is_as_recorded()
    {
        var queue = ReadRequest<QueueDescription>("net-queue-update-request", QueueName);
        var expected = Recording.ReadResponse("net-queue-list");

        var actual = Xml.Write(output => EntityXml.WriteFeed(
            output, Recording.Request("/$Resources/queues?api-version=2021-05&enrich=False&$skip=0&$top=100"),
            new FeedPage(0, 100, Recording.ReadTime(expected, "updated")), [(queue, Recording.ReadRuntime("net-queue-list"))]));

        await Assert.That(actual).IsEqualTo(WithKnownAvailability(expected));
    }

    [Test]
    public async Task List_of_topics_is_as_recorded()
    {
        var topic = ReadRequest<TopicDescription>("net-topic-update-request", TopicName);
        var expected = Recording.ReadResponse("net-topic-list");

        var actual = Xml.Write(output => EntityXml.WriteFeed(
            output, Recording.Request("/$Resources/topics?api-version=2021-05&enrich=False&$skip=0&$top=100"),
            new FeedPage(0, 100, Recording.ReadTime(expected, "updated")), [(topic, Recording.ReadRuntime("net-topic-list"))]));

        await Assert.That(actual).IsEqualTo(WithKnownAvailability(expected));
    }

    [Test]
    public async Task List_with_a_slash_in_a_name_is_as_recorded()
    {
        var expected = Recording.ReadResponse("python-queue-list-special-name");

        var actual = Xml.Write(output => EntityXml.WriteFeed(
            output, Recording.Request("/$Resources/queues?$skip=0&$top=100&api-version=2021-05"),
            new FeedPage(0, 100, Recording.ReadTime(expected, "updated")),
            [(Xml.Queue with { Name = "txt/.-_123" }, Recording.ReadRuntime("python-queue-list-special-name"))]));

        await Assert.That(actual).IsEqualTo(expected);
    }

    [Test]
    public async Task Empty_list_is_as_recorded()
    {
        var expected = Recording.ReadResponse("python-queue-list-empty");
        IReadOnlyList<(QueueDescription, EntityRuntimeInfo)> none = [];

        var actual = Xml.Write(output => EntityXml.WriteFeed(
            output, Recording.Request("/$Resources/queues?$skip=0&$top=100&api-version=2017-04", AdminApiVersion.V2017_04),
            new FeedPage(0, 100, Recording.ReadTime(expected, "updated")), none));

        await Assert.That(actual).IsEqualTo(expected);
    }

    [Test]
    public async Task Feed_for_a_missing_entity_is_as_recorded()
    {
        // The number after the GUID counts the responses of the service.
        var expected = Regex.Replace(Recording.ReadResponse("net-queue-missing"), "id=[0-9]+", "id=1");
        var id = Guid.Parse(Regex.Match(expected, "uuid:([^;]*)").Groups[1].Value);

        var actual = Xml.Write(output => NamespaceXml.WriteMissingEntity(output, id, Recording.ReadTime(expected, "updated")));

        await Assert.That(actual).IsEqualTo(expected);
    }

    [Test]
    public async Task Namespace_information_is_as_recorded()
    {
        var expected = Recording.ReadResponse("net-namespace");

        var actual = Xml.Write(output => NamespaceXml.WriteNamespaceInfo(
            output, Recording.Request("/$namespaceinfo?api-version=2021-05&enrich=False"),
            Recording.ReadTime(expected, "CreatedTime"), Recording.ReadTime(expected, "updated")));

        await Assert.That(actual).IsEqualTo(expected);
    }

    // No recording of a Premium namespace is available. The .NET SDK reads both elements:
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Administration/NamespaceProperties.cs
    [Test]
    public async Task Namespace_information_of_Premium_differs_only_in_the_tier_and_its_units()
    {
        var expected = Recording.ReadResponse("net-namespace")
            .Replace("<MessagingSKU>Standard</MessagingSKU>", "<MessagingSKU>Premium</MessagingSKU><MessagingUnits>1</MessagingUnits>", StringComparison.Ordinal);

        var actual = Xml.Write(output => NamespaceXml.WriteNamespaceInfo(
            output, Recording.Request("/$namespaceinfo?api-version=2021-05&enrich=False"),
            Recording.ReadTime(expected, "CreatedTime"), Recording.ReadTime(expected, "updated"), NamespaceTier.Premium));

        await Assert.That(expected).Contains("<MessagingUnits>");
        await Assert.That(actual).IsEqualTo(expected);
    }

    [Test]
    [Arguments("net-queue-create-conflict", 409, "SubCode=40900. Conflict. You're requesting an operation that isn't allowed in the resource's current state. To know more visit https://aka.ms/sbResourceMgrExceptions. . ")]
    [Arguments("net-topic-create-conflict", 409, "SubCode=40900. Conflict. You're requesting an operation that isn't allowed in the resource's current state. To know more visit https://aka.ms/sbResourceMgrExceptions. . ")]
    [Arguments("net-delete-missing", 404, "No service is hosted at the specified address.")]
    [Arguments("python-queue-update-lock-too-long", 400, "SubCode=40000. The supplied lock time exceeds the allowed maximum of '5' minutes. To know more visit https://aka.ms/sbResourceMgrExceptions. \r\nParameter name: LockDuration\r\nActual value was 25.00:00:00.")]
    public async Task Error_is_as_recorded(string name, int statusCode, string text)
    {
        var expected = Recording.ReadResponse(name);

        await Assert.That(WriteErrorLike(expected, statusCode, text)).IsEqualTo(expected);
    }

    [Test]
    public async Task Refusal_of_a_newer_element_is_as_recorded()
    {
        var expected = Recording.ReadResponse("python-topic-2017-unsupported");
        var result = EntityXml.ReadEntry(
            Recording.ReadBytes("python-topic-2017-unsupported-request"), "topic_can_not_be_created", AdminApiVersion.V2017_04);

        await Assert.That(result.Error.Code).IsEqualTo(BrokerErrorCode.NotSupported);
        await Assert.That(WriteErrorLike(expected, 400, "SubCode=40000. " + result.Error.Detail)).IsEqualTo(expected);
    }

    private static string WriteErrorLike(string recorded, int statusCode, string text)
    {
        var tracking = Regex.Match(recorded, "TrackingId:(.*), SystemTracker:(.*), Timestamp:(.*)</Detail>");

        return Xml.Write(output => NamespaceXml.WriteError(
            output, statusCode, text, tracking.Groups[1].Value, tracking.Groups[2].Value,
            DateTimeOffset.Parse(tracking.Groups[3].Value + "Z", System.Globalization.CultureInfo.InvariantCulture)));
    }

    private static T ReadRequest<T>(string name, string entity)
        where T : EntityDescription
    {
        var result = EntityXml.ReadEntry(Recording.ReadBytes(name), entity, AdminApiVersion.V2021_05);

        return result.IsSuccess ? (T)result.Value : throw new InvalidOperationException(result.Error.Detail);
    }

    private static EntityRuntimeInfo RuntimeOfUpdate(string recorded) =>
        default(EntityRuntimeInfo) with { UpdatedAt = Recording.ReadTime(recorded, "updated") };

    // Shortly after a change the service does not know the availability yet. Route127 always does.
    internal static string WithKnownAvailability(string recorded) => recorded.Replace(">Unknown</Entity", ">Available</Entity");

    // The recorded client turned on EnableExpress, which Route127 accepts but does not store.
    internal static string WithoutExpress(string recorded) =>
        recorded.Replace("<EnableExpress>true</EnableExpress>", "<EnableExpress>false</EnableExpress>");

    // For a queue, the service keeps the place where Python puts the forwarding settings. In the Java recordings (tag
    // java/servicebus/azure-messaging-servicebus_b03e11cf36) they have the places that Route127 always uses.
    internal static string InUsualOrder(string recorded) => MoveBehind(
        MoveBehind(recorded, "ForwardTo", "</Status>"), "ForwardDeadLetteredMessagesTo", "</EntityAvailabilityStatus>");

    private static string MoveBehind(string xml, string element, string previous)
    {
        var text = Regex.Match(xml, $"<{element}>.*?</{element}>").Value;

        return xml.Replace(text, "").Replace(previous, previous + text);
    }
}
