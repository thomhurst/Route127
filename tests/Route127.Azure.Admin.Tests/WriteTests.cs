using System.Text;
using System.Xml.Linq;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin.Tests;

public class WriteTests
{
    private static readonly AuthorizationRule[] Rules =
    [
        new("first", "key 1", "key 2", ["Manage", "Send", "Listen"]),
        new("<second> & \"others\"", "", "", []),
    ];

    [Test]
    [Arguments(EntryForm.Get)]
    [Arguments(EntryForm.Create)]
    [Arguments(EntryForm.Update)]
    public async Task Every_property_of_a_queue_survives_writing_and_reading(EntryForm form)
    {
        // No value is the default of the property or of another property of the same type.
        var queue = new QueueDescription("q")
        {
            LockDuration = TimeSpan.FromSeconds(31),
            MaxSizeInMegabytes = 2048,
            RequiresDuplicateDetection = true,
            RequiresSession = true,
            DefaultMessageTimeToLive = new TimeSpan(1, 2, 3, 4, 567),
            DeadLetteringOnMessageExpiration = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(7),
            MaxDeliveryCount = 3,
            EnableBatchedOperations = true,
            Status = "SendDisabled",
            ForwardTo = $"sb://{Recording.Host}/a/b%20c",
            UserMetadata = " <a>\r\n\t& \"é\" 🚌 ",
            AutoDeleteOnIdle = TimeSpan.FromHours(5),
            EnablePartitioning = true,
            ForwardDeadLetteredMessagesTo = $"sb://{Recording.Host}/dead",
            MaxMessageSizeInKilobytes = 512,
        };

        var result = (QueueDescription)Xml.Read(Xml.WriteQueue(queue with { AuthorizationRules = Rules }, form)).Value!;

        await Assert.That(result with { AuthorizationRules = null }).IsEqualTo(queue);
        await AssertRules(result);
    }

    [Test]
    [Arguments(EntryForm.Get)]
    [Arguments(EntryForm.Create)]
    [Arguments(EntryForm.Update)]
    public async Task Every_property_of_a_topic_survives_writing_and_reading(EntryForm form)
    {
        var topic = new TopicDescription("q")
        {
            DefaultMessageTimeToLive = TimeSpan.MaxValue,
            MaxSizeInMegabytes = 2048,
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(7),
            EnableBatchedOperations = true,
            Status = "Disabled",
            UserMetadata = "",
            SupportOrdering = true,
            AutoDeleteOnIdle = TimeSpan.FromHours(5),
            EnablePartitioning = true,
            MaxMessageSizeInKilobytes = 512,
        };

        var result = (TopicDescription)Xml.Read(Xml.WriteTopic(topic with { AuthorizationRules = Rules }, form)).Value!;

        await Assert.That(result with { AuthorizationRules = null }).IsEqualTo(topic);
        await AssertRules(result);
    }

    // The element lists of the specification in https://github.com/thomhurst/Route127/issues/23.
    [Test]
    [Arguments(EntryForm.Get, "LockDuration MaxSizeInMegabytes RequiresDuplicateDetection RequiresSession DefaultMessageTimeToLive DeadLetteringOnMessageExpiration DuplicateDetectionHistoryTimeWindow MaxDeliveryCount EnableBatchedOperations SizeInBytes MessageCount IsAnonymousAccessible AuthorizationRules Status ForwardTo CreatedAt UpdatedAt AccessedAt UserMetadata SupportOrdering CountDetails AutoDeleteOnIdle EnablePartitioning EntityAvailabilityStatus ForwardDeadLetteredMessagesTo EnableExpress MaxMessageSizeInKilobytes")]
    [Arguments(EntryForm.Create, "LockDuration MaxSizeInMegabytes RequiresDuplicateDetection RequiresSession DefaultMessageTimeToLive DeadLetteringOnMessageExpiration DuplicateDetectionHistoryTimeWindow MaxDeliveryCount EnableBatchedOperations SizeInBytes MessageCount IsAnonymousAccessible AuthorizationRules Status ForwardTo CreatedAt UpdatedAt UserMetadata SupportOrdering AutoDeleteOnIdle EnablePartitioning EntityAvailabilityStatus ForwardDeadLetteredMessagesTo EnableExpress MaxMessageSizeInKilobytes")]
    [Arguments(EntryForm.Update, "LockDuration MaxSizeInMegabytes RequiresDuplicateDetection RequiresSession DefaultMessageTimeToLive DeadLetteringOnMessageExpiration DuplicateDetectionHistoryTimeWindow MaxDeliveryCount EnableBatchedOperations IsAnonymousAccessible AuthorizationRules Status ForwardTo UpdatedAt UserMetadata SupportOrdering AutoDeleteOnIdle EnablePartitioning EntityAvailabilityStatus ForwardDeadLetteredMessagesTo EnableExpress MaxMessageSizeInKilobytes")]
    public async Task Elements_of_a_queue_are_in_the_specified_order(EntryForm form, string expected)
    {
        var queue = Xml.Queue with { ForwardTo = "a", ForwardDeadLetteredMessagesTo = "b", UserMetadata = "c" };

        await Assert.That(GetElementNames(Xml.WriteQueue(queue, form))).IsEqualTo(expected);
    }

    [Test]
    [Arguments(EntryForm.Get, "DefaultMessageTimeToLive MaxSizeInMegabytes RequiresDuplicateDetection DuplicateDetectionHistoryTimeWindow EnableBatchedOperations SizeInBytes FilteringMessagesBeforePublishing IsAnonymousAccessible AuthorizationRules Status CreatedAt UpdatedAt AccessedAt UserMetadata SupportOrdering CountDetails SubscriptionCount AutoDeleteOnIdle EnablePartitioning EntityAvailabilityStatus EnableSubscriptionPartitioning EnableExpress MaxMessageSizeInKilobytes")]
    [Arguments(EntryForm.Create, "DefaultMessageTimeToLive MaxSizeInMegabytes RequiresDuplicateDetection DuplicateDetectionHistoryTimeWindow EnableBatchedOperations SizeInBytes FilteringMessagesBeforePublishing IsAnonymousAccessible AuthorizationRules Status CreatedAt UpdatedAt UserMetadata SupportOrdering AutoDeleteOnIdle EnablePartitioning EntityAvailabilityStatus EnableSubscriptionPartitioning EnableExpress MaxMessageSizeInKilobytes")]
    [Arguments(EntryForm.Update, "DefaultMessageTimeToLive MaxSizeInMegabytes RequiresDuplicateDetection DuplicateDetectionHistoryTimeWindow EnableBatchedOperations FilteringMessagesBeforePublishing IsAnonymousAccessible AuthorizationRules Status UpdatedAt UserMetadata SupportOrdering AutoDeleteOnIdle EnablePartitioning EntityAvailabilityStatus EnableSubscriptionPartitioning EnableExpress MaxMessageSizeInKilobytes")]
    public async Task Elements_of_a_topic_are_in_the_specified_order(EntryForm form, string expected)
    {
        await Assert.That(GetElementNames(Xml.WriteTopic(Xml.Topic with { UserMetadata = "c" }, form))).IsEqualTo(expected);
    }

    [Test]
    public async Task Settings_without_a_value_leave_out_only_the_optional_elements()
    {
        var names = GetElementNames(Xml.WriteQueue(Xml.Queue)).Split(' ');

        await Assert.That(names).DoesNotContain("ForwardTo");
        await Assert.That(names).DoesNotContain("ForwardDeadLetteredMessagesTo");
        await Assert.That(names).DoesNotContain("UserMetadata");
        await Assert.That(names.Length).IsEqualTo(24);
        await Assert.That(() => Xml.WriteQueue(Xml.Queue with { LockDuration = null })).Throws<ArgumentException>();
    }

    [Test]
    public async Task Counts_and_times_come_from_the_runtime_information()
    {
        var created = new DateTimeOffset(2026, 1, 2, 5, 4, 5, 120, TimeSpan.FromHours(2));
        var runtime = new EntityRuntimeInfo(1, 2, 4, 8, 16, 32, 64, created, created.AddDays(1), created.AddTicks(9999));

        var queue = XDocument.Parse(Xml.WriteQueue(Xml.Queue, runtime: runtime)).Descendants(Xml.Description + "QueueDescription").Single();
        var topic = XDocument.Parse(Xml.WriteTopic(Xml.Topic, runtime: runtime)).Descendants(Xml.Description + "TopicDescription").Single();

        await Assert.That(Value(queue, "MessageCount")).IsEqualTo("7");
        await Assert.That(Value(queue, "SizeInBytes")).IsEqualTo("32");
        await Assert.That(Value(queue, "CreatedAt")).IsEqualTo("2026-01-02T03:04:05.12Z");
        await Assert.That(Value(queue, "UpdatedAt")).IsEqualTo("2026-01-03T03:04:05.12Z");
        await Assert.That(Value(queue, "AccessedAt")).IsEqualTo("2026-01-02T03:04:05.12Z");
        await Assert.That(string.Join(' ', queue.Element(Xml.Description + "CountDetails")!.Elements().Select(e => $"{e.Name.LocalName}={e.Value}")))
            .IsEqualTo("ActiveMessageCount=1 DeadLetterMessageCount=2 ScheduledMessageCount=4 TransferMessageCount=8 TransferDeadLetterMessageCount=16");
        await Assert.That(Value(topic, "SubscriptionCount")).IsEqualTo("64");

        static string Value(XElement description, string name) => description.Element(Xml.Description + name)!.Value;
    }

    [Test]
    [Arguments("orders", "orders")]
    [Arguments("a/b c", "a/b%20c")]
    [Arguments("sb://other.example/a/b%20c", "a/b%20c")]
    public async Task Forwarding_targets_are_written_with_the_host_of_the_request(string target, string expected)
    {
        await Assert.That(Xml.WriteQueue(Xml.Queue with { ForwardTo = target }))
            .Contains($"<ForwardTo>sb://{Recording.Host}/{expected}</ForwardTo>");
    }

    [Test]
    public async Task Only_a_slash_and_a_dollar_sign_are_not_escaped_in_the_URLs_of_a_list()
    {
        var xml = Xml.Write(output => EntityXml.WriteFeed(
            output, Recording.Request("/$Resources/queues"), default, [(Xml.Queue with { Name = "a/$b c%?#+" }, default(EntityRuntimeInfo))]));

        await Assert.That(xml).Contains($"<id>https://{Recording.Host}/a/$b%20c%25%3F%23%2B?api-version=2021-05</id>");
    }

    [Test]
    [Arguments(AdminApiVersion.V2017_04, false)]
    [Arguments(AdminApiVersion.V2021_05, true)]
    [Arguments(AdminApiVersion.V2024_05, true)]
    public async Task Size_limit_of_messages_depends_on_the_version(AdminApiVersion version, bool expected)
    {
        await Assert.That(Xml.WriteQueue(Xml.Queue, version: version).Contains("MaxMessageSizeInKilobytes")).IsEqualTo(expected);
        await Assert.That(Xml.WriteTopic(Xml.Topic, version: version).Contains("MaxMessageSizeInKilobytes")).IsEqualTo(expected);
    }

    // Expected by https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/admin/admin_client_topic_filtercount_live_test.go#L22
    [Test]
    [Arguments(AdminApiVersion.V2017_04, EntryForm.Get, false)]
    [Arguments(AdminApiVersion.V2021_05, EntryForm.Get, false)]
    [Arguments(AdminApiVersion.V2024_05, EntryForm.Get, true)]
    [Arguments(AdminApiVersion.V2024_05, EntryForm.Create, false)]
    [Arguments(AdminApiVersion.V2024_05, EntryForm.Update, false)]
    public async Task Filter_counts_are_only_in_the_newest_version(AdminApiVersion version, EntryForm form, bool expected)
    {
        var runtime = default(EntityRuntimeInfo) with { SqlFilterCount = 2, CorrelationFilterCount = 1 };
        const string counts = "</MaxMessageSizeInKilobytes><SqlFilterCount>2</SqlFilterCount><CorrelationFilterCount>1</CorrelationFilterCount></TopicDescription>";

        var entry = Xml.WriteTopic(Xml.Topic, form, version, runtime);
        var feed = Xml.Write(output => EntityXml.WriteFeed(output, Recording.Request("/", version), default, [(Xml.Topic, runtime)]));

        await Assert.That(entry.Contains(counts)).IsEqualTo(expected);
        await Assert.That(entry.Contains("FilterCount")).IsEqualTo(expected);
        await Assert.That(feed.Contains(counts)).IsEqualTo(version == AdminApiVersion.V2024_05);
        await Assert.That(Xml.Read(entry, version).IsSuccess).IsTrue();
    }

    // The next link as in the recording BasicQueueCrudOperationsAsync.json of the .NET SDK, where the pages are full.
    [Test]
    [Arguments(0, false)]
    [Arguments(1, false)]
    [Arguments(99, false)]
    [Arguments(100, true)]
    public async Task Next_link_is_directly_behind_self_and_only_on_a_full_page(int count, bool expected)
    {
        var queues = Enumerable.Range(0, count).Select(i => (Xml.Queue with { Name = $"q{i}" }, default(EntityRuntimeInfo))).ToArray();
        var request = Recording.Request("/$Resources/queues?api-version=2021-05&enrich=False&$skip=100&$top=100");

        var feed = XDocument.Parse(Xml.Write(output => EntityXml.WriteFeed(output, request, new FeedPage(100, 100, default), queues))).Root!;

        var children = feed.Elements().Select(e => e.Name.LocalName == "link" ? (string)e.Attribute("rel")! : e.Name.LocalName);
        string[] links = expected ? ["self", "next"] : ["self"];
        await Assert.That(string.Join(' ', children))
            .IsEqualTo(string.Join(' ', ["title", "id", "updated", .. links, .. Enumerable.Repeat("entry", count)]));
        if (expected)
        {
            await Assert.That((string)feed.Elements(Xml.Atom + "link").Last().Attribute("href")!)
                .IsEqualTo($"https://{Recording.Host}/$Resources/queues?api-version=2021-05&enrich=False&%24skip=200&%24top=100");
        }
    }

    [Test]
    public async Task Next_link_of_topics_uses_the_size_of_the_page_and_the_host_of_the_client()
    {
        var request = Recording.Request("/$Resources/topics", AdminApiVersion.V2024_05) with { Scheme = "http", Host = "localhost:32768" };
        (TopicDescription, EntityRuntimeInfo)[] topics = [(Xml.Topic, default)];

        var xml = Xml.Write(output => EntityXml.WriteFeed(output, request, new FeedPage(int.MaxValue, 1, default), topics));

        await Assert.That(xml).Contains("""<link rel="next" href="http://localhost:32768/$Resources/topics?api-version=2024-05&amp;enrich=False&amp;%24skip=2147483648&amp;%24top=1"/><entry """);
        await Assert.That(xml).Contains("<id>http://localhost:32768/t?api-version=2024-05</id>");
    }

    [Test]
    public async Task Page_of_size_zero_has_no_next_link()
    {
        IReadOnlyList<(QueueDescription, EntityRuntimeInfo)> none = [];

        var xml = Xml.Write(output => EntityXml.WriteFeed(output, Recording.Request("/"), new FeedPage(0, 0, default), none));

        await Assert.That(xml).DoesNotContain("next");
    }

    [Test]
    public async Task Characters_that_XML_does_not_allow_are_replaced()
    {
        const string name = "a\u0001\uD800b\uFFFF🚌\uDC00";
        const string replaced = "a\uFFFD\uFFFDb\uFFFD🚌\uFFFD";
        var request = Recording.Request("/" + name) with { NamespaceName = name };
        var queue = Xml.Queue with { Name = name, UserMetadata = name, ForwardTo = name, Status = name };

        var entry = XDocument.Parse(Xml.Write(output => EntityXml.WriteEntry(output, request, queue, default, EntryForm.Get)));
        var feed = XDocument.Parse(Xml.Write(output => EntityXml.WriteFeed(output, request, default, [(queue, default(EntityRuntimeInfo))])));
        var error = XDocument.Parse(Xml.Write(output => NamespaceXml.WriteError(output, 400, name, name, name, default)));
        var information = XDocument.Parse(Xml.Write(output => NamespaceXml.WriteNamespaceInfo(output, request, default, default)));

        await Assert.That(entry.Root!.Element(Xml.Atom + "title")!.Value).IsEqualTo(replaced);
        await Assert.That(entry.Descendants(Xml.Description + "UserMetadata").Single().Value).IsEqualTo(replaced);
        await Assert.That(feed.Descendants(Xml.Atom + "title").Last().Value).IsEqualTo(replaced);
        await Assert.That(error.Root!.Element("Detail")!.Value).StartsWith(replaced + " TrackingId:" + replaced);
        await Assert.That(information.Descendants(Xml.Description + "Name").Single().Value).IsEqualTo(replaced);
    }

    [Test]
    public async Task No_output_starts_with_a_byte_order_mark_or_a_declaration()
    {
        var request = Recording.Request("/q");
        (QueueDescription, EntityRuntimeInfo)[] queues = [(Xml.Queue, default)];
        byte[][] outputs =
        [
            Xml.WriteBytes(output => EntityXml.WriteEntry(output, request, Xml.Queue, default, EntryForm.Get)),
            Xml.WriteBytes(output => EntityXml.WriteFeed(output, request, default, queues)),
            Xml.WriteBytes(output => NamespaceXml.WriteNamespaceInfo(output, request, default, default)),
            Xml.WriteBytes(output => NamespaceXml.WriteMissingEntity(output, Guid.Empty, default)),
            Xml.WriteBytes(output => NamespaceXml.WriteError(output, 400, "", "", "", default)),
        ];

        await Assert.That(string.Join('|', outputs.Select(output => Encoding.UTF8.GetString(output, 0, 6))))
            .IsEqualTo("<entry|<feed |<entry|<feed |<Error");
    }

    private static string GetElementNames(string entry) => string.Join(
        ' ', XDocument.Parse(entry).Root!.Element(Xml.Atom + "content")!.Elements().Single().Elements().Select(e => e.Name.LocalName));

    private static async Task AssertRules(EntityDescription description)
    {
        var rules = description.AuthorizationRules!;
        await Assert.That(rules.Count).IsEqualTo(Rules.Length);
        for (var i = 0; i < Rules.Length; i++)
        {
            await Assert.That(rules[i] with { Rights = Rules[i].Rights }).IsEqualTo(Rules[i]);
            await Assert.That(string.Join(' ', rules[i].Rights)).IsEqualTo(string.Join(' ', Rules[i].Rights));
        }
    }
}
