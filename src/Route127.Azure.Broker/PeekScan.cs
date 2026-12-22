namespace Route127.Azure.Broker;

/// <summary>Reads messages without changing them.</summary>
internal static class PeekScan
{
    /// <summary>The largest number of messages that one peek returns.</summary>
    /// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas</remarks>
    public const int MaxMessages = 250;

    /// <summary>
    /// Copies messages in any state, in ascending sequence number, and returns how many. Called under the entity lock.
    /// </summary>
    /// <remarks>
    /// A locked message looks like an available one: the lock of a peeked message cannot be observed.
    /// https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-browsing
    /// </remarks>
    public static int Read(MessageStore store, long fromSequenceNumber, Span<OutgoingDelivery> destination)
    {
        var limit = Math.Min(destination.Length, MaxMessages);
        var count = 0;
        while (count < limit && store.TryFindNext(fromSequenceNumber, out var number))
        {
            destination[count++] = Read(store, number);
            fromSequenceNumber = number + 1;
        }

        return count;
    }

    /// <summary>Copies one message that exists. Called under the entity lock.</summary>
    public static OutgoingDelivery Read(MessageStore store, long sequenceNumber)
    {
        store.TryGetState(sequenceNumber, out var state);

        return store[sequenceNumber].ToDelivery(sequenceNumber, state);
    }
}
