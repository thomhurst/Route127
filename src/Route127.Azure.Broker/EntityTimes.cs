namespace Route127.Azure.Broker;

/// <summary>When an entity was created, changed and used, in UTC ticks. Changes only under the lock of the entity.</summary>
/// <remarks>
/// Clients see whole milliseconds, and tests of the .NET SDK require that a create, an update and an access that follow each
/// other closely have ascending times. A change therefore gets a time after the other two, even when the clock has not moved.
/// Repeated accesses do not move the time ahead of the clock, however many there are in one millisecond.
/// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L681-L682
/// </remarks>
internal struct EntityTimes(long createdTicks)
{
    private readonly long _created = createdTicks;
    private long _updated = createdTicks;
    private long _accessed;

    public readonly DateTimeOffset CreatedAt => new(_created, TimeSpan.Zero);

    public readonly DateTimeOffset UpdatedAt => new(_updated, TimeSpan.Zero);

    /// <summary>The last access, or <see cref="DateTimeOffset.MinValue"/> when there was none.</summary>
    public readonly DateTimeOffset AccessedAt => new(_accessed, TimeSpan.Zero);

    /// <summary>The time of a clock in UTC ticks, in whole milliseconds.</summary>
    public static long GetTicks(TimeProvider clock) => ToMilliseconds(clock.GetUtcNow().UtcTicks);

    /// <summary>Drops the part of a time in ticks that is less than a millisecond.</summary>
    public static long ToMilliseconds(long ticks) => ticks - (ticks % TimeSpan.TicksPerMillisecond);

    /// <summary>Counts the creation as the first access, as a subscription does.</summary>
    public void StartAccessedAtCreation() => _accessed = _created;

    public void MarkUpdated(long nowTicks) =>
        _updated = Math.Max(nowTicks, Math.Max(_updated, _accessed) + TimeSpan.TicksPerMillisecond);

    public void MarkAccessed(long nowTicks) =>
        _accessed = Math.Max(Math.Max(nowTicks, _accessed), _updated + TimeSpan.TicksPerMillisecond);
}
