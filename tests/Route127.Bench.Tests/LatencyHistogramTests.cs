using Route127.Bench.Common;

namespace Route127.Bench.Tests;

public class LatencyHistogramTests
{
    [Test]
    [Arguments(50, 5_000)]
    [Arguments(90, 9_000)]
    [Arguments(99, 9_900)]
    [Arguments(99.9, 9_990)]
    [Arguments(100, 10_000)]
    public async Task Percentiles_of_known_data_are_within_one_percent(double percentile, int expectedMicroseconds)
    {
        var histogram = new LatencyHistogram();
        foreach (var value in Enumerable.Range(1, 10_000).Reverse())
        {
            histogram.Record(TimeSpan.FromMicroseconds(value));
        }

        var actual = histogram.Percentile(percentile).TotalMicroseconds;

        // A bucket reports its upper end, so the value is never too low.
        await Assert.That(actual).IsGreaterThanOrEqualTo(expectedMicroseconds);
        await Assert.That(actual).IsLessThanOrEqualTo(expectedMicroseconds * 1.01);
    }

    [Test]
    public async Task One_slow_sample_changes_only_the_maximum()
    {
        var histogram = new LatencyHistogram();
        for (var index = 0; index < 999; index++)
        {
            histogram.Record(TimeSpan.FromTicks(10));
        }

        histogram.Record(TimeSpan.FromHours(1));

        await Assert.That(histogram.Percentile(99.9)).IsEqualTo(TimeSpan.FromTicks(10));
        await Assert.That(histogram.Percentile(100)).IsEqualTo(TimeSpan.FromHours(1));
        await Assert.That(histogram.Max).IsEqualTo(TimeSpan.FromHours(1));
        await Assert.That(histogram.Count).IsEqualTo(1_000);
    }

    [Test]
    public async Task Accepts_the_extremes()
    {
        var histogram = new LatencyHistogram();
        histogram.Record(TimeSpan.FromTicks(-1));
        histogram.Record(TimeSpan.MaxValue);

        await Assert.That(histogram.Percentile(50)).IsEqualTo(TimeSpan.Zero);
        await Assert.That(histogram.Percentile(100)).IsEqualTo(TimeSpan.MaxValue);
    }

    [Test]
    public async Task Counts_every_sample_of_concurrent_writers()
    {
        var histogram = new LatencyHistogram();

        Parallel.For(0, 100_000, value => histogram.Record(TimeSpan.FromTicks(value)));

        await Assert.That(histogram.Count).IsEqualTo(100_000);
        await Assert.That(histogram.Max).IsEqualTo(TimeSpan.FromTicks(99_999));
    }
}
