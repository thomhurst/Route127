namespace Route127.Amqp;

/// <summary>Converts between AMQP timestamps, which are milliseconds since the Unix epoch, and <see cref="DateTime"/>.</summary>
public static class AmqpTimestamp
{
    private const long MinMilliseconds = -62_135_596_800_000;
    private const long MaxMilliseconds = 253_402_300_799_999;

    /// <summary>
    /// The value that the Azure SDKs send for "never", which is one millisecond past the range of <see cref="DateTime"/>.
    /// </summary>
    public const long MaxValue = 253_402_300_800_000;

    /// <summary>
    /// Whether <see cref="ToDateTime"/> gives the time of the timestamp, and not the nearest one that <see cref="DateTime"/>
    /// can hold. True for <see cref="MaxValue"/>.
    /// </summary>
    public static bool IsInRange(long milliseconds) => milliseconds is >= MinMilliseconds and <= MaxValue;

    /// <summary>
    /// Returns the UTC time. A value outside the range gives <see cref="DateTime.MinValue"/> or
    /// <see cref="DateTime.MaxValue"/>.
    /// </summary>
    public static DateTime ToDateTime(long milliseconds)
    {
        if (milliseconds <= MinMilliseconds)
        {
            return DateTime.SpecifyKind(DateTime.MinValue, DateTimeKind.Utc);
        }

        // .NET and AMQPNetLite both read the last whole millisecond as the maximum.
        return milliseconds >= MaxMilliseconds
            ? DateTime.SpecifyKind(DateTime.MaxValue, DateTimeKind.Utc)
            : DateTime.UnixEpoch.AddTicks(milliseconds * TimeSpan.TicksPerMillisecond);
    }

    /// <summary>
    /// Returns the timestamp, cut to whole milliseconds. <see cref="DateTime.MaxValue"/> gives <see cref="MaxValue"/>,
    /// as in the .NET SDK. A time of unspecified kind counts as UTC.
    /// </summary>
    public static long FromDateTime(DateTime value)
    {
        if (value.Ticks == DateTime.MaxValue.Ticks)
        {
            return MaxValue;
        }

        if (value.Kind == DateTimeKind.Local)
        {
            value = value.ToUniversalTime();
        }

        return (value.Ticks - DateTime.UnixEpoch.Ticks) / TimeSpan.TicksPerMillisecond;
    }
}
