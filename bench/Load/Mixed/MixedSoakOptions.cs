using System.Text.Json.Serialization;

namespace Route127.Bench.Load.Mixed;

internal sealed record MixedSoakOptions
{
    public TimeSpan Duration { get; init; } = TimeSpan.FromHours(1);

    /// <summary>Messages per second. Null measures the peak first, and uses <see cref="Load"/> of it.</summary>
    public double? Rate { get; init; }

    /// <summary>The part of the peak that the run uses.</summary>
    public double Load { get; init; } = 0.5;

    /// <summary>How long the peak is measured.</summary>
    public TimeSpan PeakDuration { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Time before the peak or, with a fixed rate, before the run.</summary>
    public TimeSpan WarmUp { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>Clients that stay connected during the whole run.</summary>
    public int Clients { get; init; } = 4;

    public int MessageBytes { get; init; } = 1_024;

    /// <summary>How much the average memory of the last quarter can differ from that of the second quarter.</summary>
    public double MemoryChangePercent { get; init; } = 5;

    public TimeSpan SampleInterval { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How long the run waits for the remaining messages when none arrive. A client that closes can leave a message behind that
    /// is locked for <see cref="SoakPlan.Lock"/>.
    /// </summary>
    public TimeSpan DrainLimit { get; init; } = TimeSpan.FromSeconds(90);

    /// <summary>The lock duration of the queue with sessions. It must match the configuration of the server.</summary>
    public TimeSpan SessionLock { get; init; } = SoakPlan.Lock;

    /// <summary>How long the receivers keep listening after the last message. Longer than the short lock.</summary>
    public TimeSpan QuietPeriod { get; init; } = SoakPlan.LockQueueLock + TimeSpan.FromSeconds(1);

    /// <summary>How long the server has to notice that all clients are gone.</summary>
    public TimeSpan SettleLimit { get; init; } = TimeSpan.FromSeconds(30);
}

[JsonSerializable(typeof(MixedSoakOptions))]
internal sealed partial class MixedSoakJson : JsonSerializerContext;
