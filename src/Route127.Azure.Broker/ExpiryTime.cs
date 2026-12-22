namespace Route127.Azure.Broker;

/// <summary>Works out when a message expires. Times are UTC ticks of the broker clock.</summary>
internal static class ExpiryTime
{
    /// <summary>The expiry time of a message that never expires. It is later than any date.</summary>
    public const long Never = long.MaxValue;

    /// <summary>
    /// Returns when a message expires, or <see cref="Never"/>. The message may be delivered before this time, and no longer at
    /// it.
    /// </summary>
    /// <param name="timeToLive">The time-to-live that the sender asked for. Null when it set none.</param>
    /// <param name="ceiling">
    /// The value of the entity, which applies to a message without its own and is the longest that a message can have. For a
    /// subscription, the smaller one of the topic and the subscription.
    /// </param>
    /// <param name="fromTicks">The enqueued time, or for a scheduled message the time at which it becomes active.</param>
    public static long Calculate(TimeSpan? timeToLive, TimeSpan ceiling, long fromTicks)
    {
        var effective = timeToLive < ceiling ? timeToLive.GetValueOrDefault() : ceiling;

        // Subtracting cannot overflow. The largest TimeSpan, which means "never", is longer than all dates together.
        return effective.Ticks > DateTimeOffset.MaxValue.UtcTicks - fromTicks ? Never : fromTicks + effective.Ticks;
    }
}
