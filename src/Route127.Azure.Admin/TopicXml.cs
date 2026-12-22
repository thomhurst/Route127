using Route127.Azure.Broker;
using static Route127.Azure.Admin.DescriptionElements;

namespace Route127.Azure.Admin;

internal static class TopicXml
{
    /// <summary>The elements of a topic, in the order of the recorded responses.</summary>
    public static readonly DescriptionTable<TopicDescription> Table = new("TopicDescription",
    [
        DefaultMessageTimeToLive<TopicDescription>(),
        Int64<TopicDescription>("MaxSizeInMegabytes", t => t.MaxSizeInMegabytes, (t, value) => t with { MaxSizeInMegabytes = value }),
        Boolean<TopicDescription>("RequiresDuplicateDetection", t => t.RequiresDuplicateDetection, (t, value) => t with { RequiresDuplicateDetection = value }),
        Duration<TopicDescription>("DuplicateDetectionHistoryTimeWindow", t => t.DuplicateDetectionHistoryTimeWindow, (t, value) => t with { DuplicateDetectionHistoryTimeWindow = value }),
        EnableBatchedOperations<TopicDescription>(),
        SizeInBytes<TopicDescription>(),
        Unsupported<TopicDescription>("FilteringMessagesBeforePublishing"),

        // Route127 accepts requests without credentials for every entity, so there is nothing to turn on.
        Fixed<TopicDescription>("IsAnonymousAccessible", false),
        AuthorizationRules<TopicDescription>(),
        Status<TopicDescription>(),
        CreatedAt<TopicDescription>(),
        UpdatedAt<TopicDescription>(),
        AccessedAt<TopicDescription>(),
        UserMetadata<TopicDescription>(),
        Boolean<TopicDescription>("SupportOrdering", t => t.SupportOrdering, (t, value) => t with { SupportOrdering = value }),
        CountDetails<TopicDescription>(),
        new("SubscriptionCount", (writer, name, source) => writer.Write(name, source.Runtime.SubscriptionCount))
        {
            Forms = EntryForm.Get,
        },
        AutoDeleteOnIdle<TopicDescription>(),
        Boolean<TopicDescription>("EnablePartitioning", t => t.EnablePartitioning, (t, value) => t with { EnablePartitioning = value }),
        EntityAvailabilityStatus<TopicDescription>(),
        Unsupported<TopicDescription>("EnableSubscriptionPartitioning"),

        // Only changes when the service writes messages to disk, which Route127 never does.
        Fixed<TopicDescription>("EnableExpress", false),
        Int64<TopicDescription>("MaxMessageSizeInKilobytes", t => t.MaxMessageSizeInKilobytes, (t, value) => t with { MaxMessageSizeInKilobytes = value }) with
        {
            Since = AdminApiVersion.V2021_05,
        },
        new("SqlFilterCount", (writer, name, source) => writer.Write(name, source.Runtime.SqlFilterCount))
        {
            Forms = EntryForm.Get,
            Since = AdminApiVersion.V2024_05,
        },
        new("CorrelationFilterCount", (writer, name, source) => writer.Write(name, source.Runtime.CorrelationFilterCount))
        {
            Forms = EntryForm.Get,
            Since = AdminApiVersion.V2024_05,
        },
    ]);
}
