using Route127.Bench.Common;

namespace Route127.Bench.Load.Mixed;

/// <summary>The average memory of the server in the second and in the last quarter of a run.</summary>
internal sealed record SoakMemory(double EarlyBytes, double LateBytes)
{
    public double ChangePercent => (LateBytes - EarlyBytes) / EarlyBytes * 100;

    /// <summary>Returns null when one of the two quarters has no reading.</summary>
    public static SoakMemory? Create(IReadOnlyList<MemorySample> samples, TimeSpan duration)
    {
        var early = Average(0.25, 0.5);
        var late = Average(0.75, 1);
        return early is null || late is null ? null : new SoakMemory(early.Value, late.Value);

        double? Average(double from, double to) => samples
            .Where(sample => sample.ElapsedSeconds >= from * duration.TotalSeconds && sample.ElapsedSeconds <= to * duration.TotalSeconds)
            .Average(sample => (double?)sample.ServerRssBytes);
    }
}
