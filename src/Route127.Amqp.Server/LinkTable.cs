namespace Route127.Amqp.Server;

/// <summary>Limits the memory of the tables in which an AMQP session has its links.</summary>
internal static class LinkTable
{
    /// <summary>A table up to this size is kept when it is empty. A size that a dictionary can have.</summary>
    public const int KeptCapacity = 17;

    /// <summary>
    /// Gives memory back when less than a quarter of a table is used. Call it after a link was removed. Otherwise a client could
    /// open many links in one session after the other, and each session would keep a large table.
    /// </summary>
    public static void Shrink<TKey, TValue>(Dictionary<TKey, TValue> links)
        where TKey : notnull
    {
        if (links.Capacity > KeptCapacity && links.Count < links.Capacity / 4)
        {
            links.TrimExcess(Math.Max(2 * links.Count, KeptCapacity));
        }
    }
}
