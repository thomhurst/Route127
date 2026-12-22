using Route127.Azure.Broker;
using static Route127.Azure.Admin.DescriptionElements;

namespace Route127.Azure.Admin;

internal static class QueueXml
{
    /// <summary>The elements of a queue, in the order of the recorded responses.</summary>
    public static readonly DescriptionTable<QueueDescription> Table = new("QueueDescription",
    [
        Duration<QueueDescription>("LockDuration", q => q.LockDuration, (q, value) => q with { LockDuration = value }),
        Int64<QueueDescription>("MaxSizeInMegabytes", q => q.MaxSizeInMegabytes, (q, value) => q with { MaxSizeInMegabytes = value }),
        Boolean<QueueDescription>("RequiresDuplicateDetection", q => q.RequiresDuplicateDetection, (q, value) => q with { RequiresDuplicateDetection = value }),
        Boolean<QueueDescription>("RequiresSession", q => q.RequiresSession, (q, value) => q with { RequiresSession = value }),
        DefaultMessageTimeToLive<QueueDescription>(),
        Boolean<QueueDescription>("DeadLetteringOnMessageExpiration", q => q.DeadLetteringOnMessageExpiration, (q, value) => q with { DeadLetteringOnMessageExpiration = value }),
        Duration<QueueDescription>("DuplicateDetectionHistoryTimeWindow", q => q.DuplicateDetectionHistoryTimeWindow, (q, value) => q with { DuplicateDetectionHistoryTimeWindow = value }),
        Int32<QueueDescription>("MaxDeliveryCount", q => q.MaxDeliveryCount, (q, value) => q with { MaxDeliveryCount = value }),
        EnableBatchedOperations<QueueDescription>(),
        SizeInBytes<QueueDescription>(),
        new("MessageCount", (writer, name, source) => writer.Write(
            name, source.Runtime.ActiveMessageCount + source.Runtime.DeadLetterMessageCount + source.Runtime.ScheduledMessageCount))
        {
            Forms = EntryForm.Get | EntryForm.Create,
        },

        // Route127 accepts requests without credentials for every entity, so there is nothing to turn on.
        Fixed<QueueDescription>("IsAnonymousAccessible", false),
        AuthorizationRules<QueueDescription>(),
        Status<QueueDescription>(),
        ForwardingTarget<QueueDescription>("ForwardTo", q => q.ForwardTo, (q, value) => q with { ForwardTo = value }),
        CreatedAt<QueueDescription>(),
        UpdatedAt<QueueDescription>(),
        AccessedAt<QueueDescription>(),
        UserMetadata<QueueDescription>(),

        // A queue always keeps the order, also for a client that does not need it.
        Fixed<QueueDescription>("SupportOrdering", true),
        CountDetails<QueueDescription>(),
        AutoDeleteOnIdle<QueueDescription>(),
        Boolean<QueueDescription>("EnablePartitioning", q => q.EnablePartitioning, (q, value) => q with { EnablePartitioning = value }),
        EntityAvailabilityStatus<QueueDescription>(),
        ForwardingTarget<QueueDescription>("ForwardDeadLetteredMessagesTo", q => q.ForwardDeadLetteredMessagesTo, (q, value) => q with { ForwardDeadLetteredMessagesTo = value }),

        // Only changes when the service writes messages to disk, which Route127 never does.
        Fixed<QueueDescription>("EnableExpress", false),
        Int64<QueueDescription>("MaxMessageSizeInKilobytes", q => q.MaxMessageSizeInKilobytes, (q, value) => q with { MaxMessageSizeInKilobytes = value }) with
        {
            Since = AdminApiVersion.V2021_05,
        },
    ]);
}
