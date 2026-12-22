using System.Buffers;
using System.Text;
using System.Xml.Linq;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin.Tests;

internal static class Xml
{
    public static readonly XNamespace Atom = "http://www.w3.org/2005/Atom";
    public static readonly XNamespace Description = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";

    /// <summary>A queue with the defaults of the service.</summary>
    public static readonly QueueDescription Queue = new("q")
    {
        LockDuration = TimeSpan.FromMinutes(1),
        MaxSizeInMegabytes = 1024,
        RequiresDuplicateDetection = false,
        RequiresSession = false,
        DefaultMessageTimeToLive = TimeSpan.MaxValue,
        DeadLetteringOnMessageExpiration = false,
        DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(10),
        MaxDeliveryCount = 10,
        EnableBatchedOperations = true,
        Status = "Active",
        AutoDeleteOnIdle = TimeSpan.MaxValue,
        EnablePartitioning = false,
        MaxMessageSizeInKilobytes = 256,
    };

    /// <summary>A topic with the defaults of the service.</summary>
    public static readonly TopicDescription Topic = new("t")
    {
        DefaultMessageTimeToLive = TimeSpan.MaxValue,
        MaxSizeInMegabytes = 1024,
        RequiresDuplicateDetection = false,
        DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(10),
        EnableBatchedOperations = true,
        Status = "Active",
        SupportOrdering = true,
        AutoDeleteOnIdle = TimeSpan.MaxValue,
        EnablePartitioning = false,
        MaxMessageSizeInKilobytes = 256,
    };

    /// <summary>A subscription with the defaults of the service.</summary>
    public static readonly SubscriptionDescription Subscription = new("t", "s")
    {
        LockDuration = TimeSpan.FromMinutes(1),
        RequiresSession = false,
        DefaultMessageTimeToLive = TimeSpan.MaxValue,
        DeadLetteringOnMessageExpiration = false,
        DeadLetteringOnFilterEvaluationExceptions = true,
        MaxDeliveryCount = 10,
        EnableBatchedOperations = true,
        Status = "Active",
        AutoDeleteOnIdle = TimeSpan.MaxValue,
    };

    public static byte[] WriteBytes(Action<IBufferWriter<byte>> write)
    {
        var output = new ArrayBufferWriter<byte>();
        write(output);

        return output.WrittenSpan.ToArray();
    }

    public static string Write(Action<IBufferWriter<byte>> write) => Recording.Normalize(Encoding.UTF8.GetString(WriteBytes(write)));

    public static string WriteQueue(
        QueueDescription queue, EntryForm form = EntryForm.Get, AdminApiVersion version = AdminApiVersion.V2021_05,
        EntityRuntimeInfo runtime = default) =>
        Write(output => EntityXml.WriteEntry(output, Recording.Request("/q", version), queue, runtime, form));

    public static string WriteTopic(
        TopicDescription topic, EntryForm form = EntryForm.Get, AdminApiVersion version = AdminApiVersion.V2021_05,
        EntityRuntimeInfo runtime = default) =>
        Write(output => EntityXml.WriteEntry(output, Recording.Request("/t", version), topic, runtime, form));

    public static string WriteSubscription(
        SubscriptionDescription subscription, EntryForm form = EntryForm.Get, EntityRuntimeInfo runtime = default) =>
        Write(output => SubscriptionEntryXml.WriteEntry(
            output, Recording.Request("/t/Subscriptions/s"), subscription, runtime, form));

    public static string WriteRule(RuleDescription rule, EntryForm form = EntryForm.Get) =>
        Write(output => SubscriptionEntryXml.WriteEntry(output, Recording.Request("/t/Subscriptions/s/Rules/r"), rule, form));

    public static BrokerResult<SubscriptionEntry> ReadSubscription(string xml) =>
        SubscriptionEntryXml.ReadSubscription(Encoding.UTF8.GetBytes(xml), "t", "s", AdminApiVersion.V2021_05);

    public static BrokerResult<RuleDescription> ReadRule(string xml) =>
        SubscriptionEntryXml.ReadRule(Encoding.UTF8.GetBytes(xml), "r");

    public static BrokerResult<EntityDescription> Read(string xml, AdminApiVersion version = AdminApiVersion.V2021_05) =>
        EntityXml.ReadEntry(Encoding.UTF8.GetBytes(xml), "q", version);

    /// <summary>Returns an entry around the XML of a description, with the namespace of descriptions as the default.</summary>
    public static string Entry(string description) =>
        $"""<a:entry xmlns:a="{Atom}" xmlns="{Description}" xmlns:i="http://www.w3.org/2001/XMLSchema-instance"><a:content type="application/xml">{description}</a:content></a:entry>""";
}
