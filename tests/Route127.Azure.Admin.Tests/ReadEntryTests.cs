using System.Text;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin.Tests;

public class ReadEntryTests
{
    [Test]
    public async Task Reads_the_recorded_request_for_a_queue()
    {
        var result = EntityXml.ReadEntry(Recording.ReadBytes("net-queue-create-request"), "orders", AdminApiVersion.V2021_05);

        var queue = (QueueDescription)result.Value!;
        var rule = queue.AuthorizationRules!.Single();
        const string key = "SanitizedSanitizedSanitizedSanitizedSanitize";
        await Assert.That(queue with { AuthorizationRules = null }).IsEqualTo(new QueueDescription("orders")
        {
            LockDuration = TimeSpan.FromSeconds(45),
            MaxSizeInMegabytes = 1024,
            RequiresDuplicateDetection = true,
            RequiresSession = false,
            DefaultMessageTimeToLive = TimeSpan.FromDays(2),
            DeadLetteringOnMessageExpiration = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(1),
            MaxDeliveryCount = 8,
            EnableBatchedOperations = false,
            Status = "Disabled",
            UserMetadata = "BasicQueueCrudOperations",
            AutoDeleteOnIdle = TimeSpan.FromHours(1),
            EnablePartitioning = false,
        });
        await Assert.That((rule.KeyName, rule.PrimaryKey, rule.SecondaryKey)).IsEqualTo(("allClaims", key, key));
        await Assert.That(string.Join(' ', rule.Rights)).IsEqualTo("Manage Send Listen");
    }

    [Test]
    public async Task Reads_the_recorded_request_for_a_topic()
    {
        var result = EntityXml.ReadEntry(Recording.ReadBytes("net-topic-create-request"), "news", AdminApiVersion.V2021_05);

        var topic = (TopicDescription)result.Value!;
        await Assert.That(topic.AuthorizationRules!.Single().KeyName).IsEqualTo("allClaims");
        await Assert.That(topic with { AuthorizationRules = null }).IsEqualTo(new TopicDescription("news")
        {
            DefaultMessageTimeToLive = TimeSpan.FromDays(2),
            MaxSizeInMegabytes = 1024,
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(1),
            EnableBatchedOperations = true,
            Status = "Active",
            UserMetadata = "BasicTopicCrudOperations",
            SupportOrdering = false,
            AutoDeleteOnIdle = TimeSpan.FromHours(1),
            EnablePartitioning = false,
        });
    }

    [Test]
    public async Task Reads_other_prefixes_and_a_different_order_from_Python()
    {
        var result = EntityXml.ReadEntry(Recording.ReadBytes("python-queue-create-request"), "q", AdminApiVersion.V2021_05);

        var queue = (QueueDescription)result.Value!;
        await Assert.That(queue.LockDuration).IsEqualTo(TimeSpan.FromSeconds(13));
        await Assert.That(queue.EnablePartitioning).IsTrue();
        await Assert.That(queue.ForwardTo).IsEqualTo("sb://example.servicebus.windows.net/aghadh");
        await Assert.That(queue.ForwardDeadLetteredMessagesTo).IsEqualTo("sb://example.servicebus.windows.net/aghadh");
        await Assert.That(string.Join(' ', queue.AuthorizationRules!.Single().Rights)).IsEqualTo("Manage Listen Send");
    }

    [Test]
    [Arguments("python-queue-update-request")]
    [Arguments("python-topic-update-request")]
    public async Task Ignores_the_read_only_elements_that_Python_sends_back(string name)
    {
        var result = EntityXml.ReadEntry(Recording.ReadBytes(name), "q", AdminApiVersion.V2021_05);

        await Assert.That(result.IsSuccess).IsTrue();
        await Assert.That(result.Value!.DefaultMessageTimeToLive).IsEqualTo(new TimeSpan(0, 11, 2));
    }

    [Test]
    public async Task Reads_the_empty_request_from_Python()
    {
        var result = EntityXml.ReadEntry(Recording.ReadBytes("python-queue-2017-create-request"), "q", AdminApiVersion.V2017_04);

        await Assert.That(result.Value).IsEqualTo(new QueueDescription("q"));
    }

    [Test]
    [Arguments("<QueueDescription/>")]
    [Arguments("<QueueDescription></QueueDescription>")]
    [Arguments("<QueueDescription><SizeInBytes>x</SizeInBytes><SkippedUpdate>x</SkippedUpdate><New><LockDuration>x</LockDuration></New></QueueDescription>")]
    [Arguments("""<QueueDescription><LockDuration i:nil="true"/></QueueDescription>""")]
    [Arguments("""<QueueDescription><LockDuration xmlns="urn:other">x</LockDuration></QueueDescription>""")]
    [Arguments("""<!-- c --><Other/><QueueDescription> text <!-- c --><?pi?></QueueDescription>""")]
    public async Task Elements_without_a_known_name_are_not_supplied(string description)
    {
        await Assert.That(Xml.Read(Xml.Entry(description)).Value).IsEqualTo(new QueueDescription("q"));
    }

    [Test]
    public async Task Accepts_a_byte_order_mark()
    {
        byte[] body = [.. Encoding.UTF8.Preamble, .. Encoding.UTF8.GetBytes(Xml.Entry("<TopicDescription/>"))];

        await Assert.That(EntityXml.ReadEntry(body, "t", AdminApiVersion.V2021_05).Value).IsEqualTo(new TopicDescription("t"));
    }

    [Test]
    [Arguments("P10675199DT2H48M5.4775807S")]
    [Arguments("P10675199DT2H48M5.477S")]
    [Arguments("P10675199DT2H48M5.477539S")]
    [Arguments("P10675200D")]
    [Arguments("P2147483647D")]
    public async Task Unlimited_durations_become_the_largest_value(string text)
    {
        var result = Xml.Read(Xml.Entry($"<QueueDescription><AutoDeleteOnIdle>{text}</AutoDeleteOnIdle></QueueDescription>"));

        await Assert.That(result.Value!.AutoDeleteOnIdle).IsEqualTo(TimeSpan.MaxValue);
    }

    [Test]
    public async Task Long_durations_below_the_limit_are_kept()
    {
        var result = Xml.Read(Xml.Entry("<QueueDescription><AutoDeleteOnIdle>P10675199D</AutoDeleteOnIdle></QueueDescription>"));

        await Assert.That(result.Value!.AutoDeleteOnIdle).IsEqualTo(TimeSpan.FromDays(10675199));
    }

    [Test]
    [Arguments("LockDuration", "00:01:00")]
    [Arguments("LockDuration", "")]
    [Arguments("LockDuration", "-P99999999999D")]
    [Arguments("LockDuration", "<Child/>")]
    [Arguments("MaxDeliveryCount", "2147483648")]
    [Arguments("MaxDeliveryCount", "1.5")]
    [Arguments("MaxSizeInMegabytes", "many")]
    [Arguments("RequiresSession", "yes")]
    [Arguments("EnableExpress", "yes")]
    [Arguments("UserMetadata", "a<Child/>")]
    public async Task Value_of_the_wrong_type_is_an_error_that_names_the_element(string element, string value)
    {
        var result = Xml.Read(Xml.Entry($"<QueueDescription><{element}>{value}</{element}></QueueDescription>"));

        await Assert.That(result.Error.Code).IsEqualTo(BrokerErrorCode.InvalidArgument);
        await Assert.That(result.Error.Detail).StartsWith($"Bad Request. The value of {element} must be ");
    }

    [Test]
    [Arguments("")]
    [Arguments("not XML")]
    [Arguments("<entry")]
    [Arguments("""<entry xmlns="http://www.w3.org/2005/Atom">""")]
    [Arguments("<!DOCTYPE entry><entry/>")]
    [Arguments("""<!DOCTYPE a [<!ENTITY e SYSTEM "file:///etc/passwd">]><a>&e;</a>""")]
    [Arguments("""<?xml version="1.0" encoding="no-such-encoding"?><entry/>""")]
    [Arguments("""<?xml version="1.0" encoding="utf-16"?><entry/>""")]
    [Arguments("<entry/>")]
    [Arguments("""<entry xmlns="http://www.w3.org/2005/Atom"/>""")]
    [Arguments("""<entry xmlns="http://www.w3.org/2005/Atom"><content/></entry>""")]
    public async Task Body_without_a_description_is_an_error(string body)
    {
        var result = Xml.Read(body);

        await Assert.That(result.Error.Code).IsEqualTo(BrokerErrorCode.InvalidArgument);
        await Assert.That(result.Error.Detail).StartsWith("Bad Request. The body ");
    }

    [Test]
    [Arguments("<SubscriptionDescription/>")]
    [Arguments("<QueueDescription>&#x1;</QueueDescription>")]
    [Arguments("<QueueDescription>&undefined;</QueueDescription>")]
    public async Task Other_content_is_an_error(string description)
    {
        await Assert.That(Xml.Read(Xml.Entry(description)).Error.Code).IsEqualTo(BrokerErrorCode.InvalidArgument);
    }

    [Test]
    public async Task Invalid_XML_behind_the_description_is_an_error()
    {
        await Assert.That(Xml.Read(Xml.Entry("<QueueDescription/>") + "<").IsSuccess).IsFalse();
    }

    // Cuts and changes a request at every position. The result does not matter, but there must be one.
    [Test]
    public async Task Damaged_requests_never_throw()
    {
        var original = Recording.ReadBytes("python-queue-create-request");
        var failures = 0;
        for (var i = 0; i < original.Length; i++)
        {
            failures += Read(original.AsMemory(0, i));
            foreach (var replacement in "<>&\"/\0\u0080"u8)
            {
                var changed = original.ToArray();
                changed[i] = replacement;
                failures += Read(changed);
            }
        }

        await Assert.That(failures).IsGreaterThan(original.Length);

        static int Read(ReadOnlyMemory<byte> body) => EntityXml.ReadEntry(body, "q", AdminApiVersion.V2021_05).IsSuccess ? 0 : 1;
    }

    [Test]
    [Arguments("QueueDescription")]
    [Arguments("TopicDescription")]
    public async Task Version_2017_04_refuses_the_size_limit_of_messages(string description)
    {
        var body = Xml.Entry($"<{description}><MaxMessageSizeInKilobytes>1024</MaxMessageSizeInKilobytes></{description}>");

        await Assert.That(Xml.Read(body, AdminApiVersion.V2017_04).Error.Detail).Contains($"type '{description}' has unsupported");
        await Assert.That(Xml.Read(body, AdminApiVersion.V2021_05).IsSuccess).IsTrue();
        await Assert.That(Xml.Read(body, AdminApiVersion.V2024_05).IsSuccess).IsTrue();
    }

    [Test]
    [Arguments("FilteringMessagesBeforePublishing")]
    [Arguments("EnableSubscriptionPartitioning")]
    public async Task Features_that_Route127_does_not_have_are_refused(string element)
    {
        var on = Xml.Read(Xml.Entry($"<TopicDescription><{element}>true</{element}></TopicDescription>"));
        var off = Xml.Read(Xml.Entry($"<TopicDescription><{element}>false</{element}></TopicDescription>"));

        await Assert.That(on.Error).IsEqualTo(new BrokerError(BrokerErrorCode.NotSupported, $"{element} is not supported by Route127."));
        await Assert.That(off.IsSuccess).IsTrue();
    }
}
