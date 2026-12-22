namespace Route127.Bench.Common;

public static class Percentiles
{
    /// <summary>Returns the smallest value that is at least as large as the given share of the values.</summary>
    public static double NearestRank(IEnumerable<double> values, double percentile)
    {
        var sorted = values.Order().ToArray();
        ArgumentOutOfRangeException.ThrowIfZero(sorted.Length, nameof(values));
        return sorted[Math.Clamp((int)RankOf(percentile, sorted.Length) - 1, 0, sorted.Length - 1)];
    }

    /// <summary>
    /// Returns how many of the values the percentile covers. The nearest double to 99.9 is slightly larger, and 99.9% of
    /// 1000 would then round up to the maximum. Rounding to a decimal number first removes that error.
    /// </summary>
    internal static long RankOf(double percentile, long count) =>
        (long)Math.Ceiling(Math.Round((decimal)percentile, 6) * count / 100);

    /// <summary>Returns the middle value, or the mean of the two middle values.</summary>
    public static double Median(IEnumerable<double> values)
    {
        var sorted = values.Order().ToArray();
        ArgumentOutOfRangeException.ThrowIfZero(sorted.Length, nameof(values));
        var middle = sorted.Length / 2;
        return sorted.Length % 2 == 1 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
    }
}
