using Route127.Azure.Broker;
using static Route127.Azure.Admin.DescriptionElements;

namespace Route127.Azure.Admin;

internal static class SubscriptionXml
{
    /// <summary>The element of a request that has the first rule. No response has it.</summary>
    public const string DefaultRule = "DefaultRuleDescription";

    /// <summary>The elements of a subscription, in the order of the recorded responses.</summary>
    public static readonly DescriptionTable<SubscriptionDescription> Table = new("SubscriptionDescription",
    [
        Duration<SubscriptionDescription>("LockDuration", s => s.LockDuration, (s, value) => s with { LockDuration = value }),
        Boolean<SubscriptionDescription>("RequiresSession", s => s.RequiresSession, (s, value) => s with { RequiresSession = value }),
        DefaultMessageTimeToLive<SubscriptionDescription>(),
        Boolean<SubscriptionDescription>("DeadLetteringOnMessageExpiration", s => s.DeadLetteringOnMessageExpiration, (s, value) => s with { DeadLetteringOnMessageExpiration = value }),
        Boolean<SubscriptionDescription>("DeadLetteringOnFilterEvaluationExceptions", s => s.DeadLetteringOnFilterEvaluationExceptions, (s, value) => s with { DeadLetteringOnFilterEvaluationExceptions = value }),

        // A scheduled message counts on the topic.
        new("MessageCount", (writer, name, source) => writer.Write(
            name, source.Runtime.ActiveMessageCount + source.Runtime.DeadLetterMessageCount)),
        Int32<SubscriptionDescription>("MaxDeliveryCount", s => s.MaxDeliveryCount, (s, value) => s with { MaxDeliveryCount = value }),
        EnableBatchedOperations<SubscriptionDescription>(),
        Status<SubscriptionDescription>(),
        ForwardingTarget<SubscriptionDescription>("ForwardTo", s => s.ForwardTo, (s, value) => s with { ForwardTo = value }),
        new("CreatedAt", (writer, name, source) => writer.WriteExact(name, source.Runtime.CreatedAt)),
        new("UpdatedAt", (writer, name, source) => writer.WriteExact(name, source.Runtime.UpdatedAt)),
        new("AccessedAt", (writer, name, source) =>
        {
            if (source.Form == EntryForm.Get)
            {
                writer.WriteExact(name, source.Runtime.AccessedAt);
            }
            else
            {
                // Without a time zone, as in the recorded responses.
                writer.Write(name, "0001-01-01T00:00:00");
            }
        }),
        UserMetadata<SubscriptionDescription>(),
        CountDetails<SubscriptionDescription>(prefix: "d3p1"),
        ForwardingTarget<SubscriptionDescription>("ForwardDeadLetteredMessagesTo", s => s.ForwardDeadLetteredMessagesTo, (s, value) => s with { ForwardDeadLetteredMessagesTo = value }),
        AutoDeleteOnIdle<SubscriptionDescription>(),
        EntityAvailabilityStatus<SubscriptionDescription>(),
        Unsupported<SubscriptionDescription>("IsClientAffine"),
    ]);
}
