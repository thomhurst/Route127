namespace Route127.Azure.Broker;

/// <summary>The tier of Azure Service Bus that a namespace has. It decides how large messages can be.</summary>
public enum NamespaceTier
{
    /// <summary>Messages of up to 1 MB.</summary>
    Standard,

    /// <summary>Messages of up to 100 MB. Partitioned entities and non-exclusive sessions are not supported in this tier either.</summary>
    Premium,
}

/// <summary>The limits that depend on the tier.</summary>
/// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas</remarks>
public static class NamespaceTierLimits
{
    /// <summary>Returns the size limit of one message for entities whose description does not set one.</summary>
    public static long GetDefaultMessageSizeInKilobytes(this NamespaceTier tier) => tier == NamespaceTier.Premium ? 1024 : 256;

    /// <summary>Returns the largest size limit of one message that an entity can have.</summary>
    public static long GetMaxMessageSizeInKilobytes(this NamespaceTier tier) => tier == NamespaceTier.Premium ? 100 * 1024 : 1024;
}
