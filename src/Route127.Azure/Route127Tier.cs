namespace Route127.Azure;

/// <summary>A tier of Azure Service Bus.</summary>
public enum Route127Tier
{
    /// <summary>The Standard tier, with messages of up to 1 MB.</summary>
    Standard,

    /// <summary>
    /// The Premium tier, with messages of up to 100 MB. Partitioned entities and non-exclusive sessions, which this tier has in Azure,
    /// are not supported.
    /// </summary>
    Premium,
}
