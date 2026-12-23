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
    /// <remarks>
    /// Without an expiry time, the client sees the values of the sender. That is right for a time-to-live that comes from the
    /// entity, which a peek does not show, and for a scheduled message, whose time-to-live has not started.
    /// https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-browsing
    /// </remarks>
    public static OutgoingDelivery Read(MessageStore store, long sequenceNumber)
    {
        store.TryGetState(sequenceNumber, out var state);

        ref readonly var stored = ref store[sequenceNumber];
        var expiryTicks = stored.HasOwnTimeToLive && state != StoredState.Scheduled ? store.GetExpiryTicks(sequenceNumber) : ExpiryTime.Never;

        return stored.ToDelivery(sequenceNumber, state, expiryTicks);
    }
}
