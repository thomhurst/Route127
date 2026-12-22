using System.Numerics;

namespace Route127.Bench.Common;

/// <summary>
/// Counts durations in buckets, so its memory does not grow with the number of samples. Each power of two is split into
/// 128 equal buckets, so a reported value is at most 0.8% above the real one. Safe for concurrent writers.
/// </summary>
public sealed class LatencyHistogram
{
    private const int SubBucketBits = 7;
    private const int SubBuckets = 1 << SubBucketBits;

    // Values below SubBuckets have a bucket each. Every further power of two up to 2^62 has SubBuckets of its own.
    private readonly long[] _counts = new long[(63 - SubBucketBits + 1) * SubBuckets];
    private long _count;
    private long _max;

    public long Count => Volatile.Read(ref _count);

    /// <summary>The largest recorded duration. It is exact.</summary>
    public TimeSpan Max => TimeSpan.FromTicks(Volatile.Read(ref _max));

    public void Record(TimeSpan duration)
    {
        var ticks = Math.Max(0, duration.Ticks);
        Interlocked.Increment(ref _counts[IndexOf(ticks)]);
        Interlocked.Increment(ref _count);

        var max = Volatile.Read(ref _max);
        while (ticks > max)
        {
            var seen = Interlocked.CompareExchange(ref _max, ticks, max);
            if (seen == max)
            {
                break;
            }

            max = seen;
        }
    }

    /// <summary>Returns the duration that the given percentage of the samples do not exceed.</summary>
    public TimeSpan Percentile(double percentile)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(percentile);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(percentile, 100);

        var total = Count;
        if (total == 0)
        {
            throw new InvalidOperationException("The histogram is empty.");
        }

        var rank = Math.Max(1, Percentiles.RankOf(percentile, total));
        long seen = 0;
        for (var index = 0; index < _counts.Length; index++)
        {
            seen += Volatile.Read(ref _counts[index]);
            if (seen >= rank)
            {
                return TimeSpan.FromTicks(Math.Min(HighestValueIn(index), Max.Ticks));
            }
        }

        return Max;
    }

    private static int IndexOf(long ticks)
    {
        if (ticks < SubBuckets)
        {
            return (int)ticks;
        }

        var shift = BitOperations.Log2((ulong)ticks) - SubBucketBits;
        return ((shift + 1) << SubBucketBits) + (int)((ticks >> shift) - SubBuckets);
    }

    private static long HighestValueIn(int index)
    {
        if (index < SubBuckets)
        {
            return index;
        }

        var shift = (index >> SubBucketBits) - 1;
        return ((long)((index & (SubBuckets - 1)) + SubBuckets + 1) << shift) - 1;
    }
}
