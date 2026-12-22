using BenchmarkDotNet.Attributes;
using Route127.Bench.Common;

namespace Route127.Bench.Micro.Harness;

/// <summary>
/// The load tool records every message in this histogram, so the cost of a recording is part of what it measures.
/// </summary>
public class LatencyHistogramBenchmarks
{
    private const int Samples = 1_024;

    private readonly LatencyHistogram _histogram = new();
    private readonly TimeSpan[] _durations = new TimeSpan[Samples];

    [GlobalSetup]
    public void CreateDurations()
    {
        var random = new Random(127);
        for (var index = 0; index < Samples; index++)
        {
            _durations[index] = TimeSpan.FromMicroseconds(random.Next(50, 5_000));
        }
    }

    [Benchmark(OperationsPerInvoke = Samples)]
    public void Record()
    {
        foreach (var duration in _durations)
        {
            _histogram.Record(duration);
        }
    }
}
