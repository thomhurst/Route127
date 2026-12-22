namespace Route127.Bench.Common;

/// <summary>The change from one group of runs to another, in percent of the base.</summary>
public sealed record Change(double Percent, double LowPercent, double HighPercent, double Confidence);

/// <summary>
/// Calculates a confidence interval for the ratio between two groups of runs, by inverting the Mann-Whitney test. It
/// makes no assumption about how the numbers are distributed, which suits a handful of runs on a noisy machine, and it
/// gives the same answer every time. The estimate is the median of all candidate/base ratios (Hodges-Lehmann).
/// </summary>
public static class RankInterval
{
    public const double RequiredConfidence = 0.95;

    /// <summary>Returns null when there are too few runs for a 95% interval. Four of each are enough.</summary>
    public static Change? Calculate(IReadOnlyList<double> baseValues, IReadOnlyList<double> candidateValues)
    {
        var ratios = baseValues
            .SelectMany(_ => candidateValues, Ratio)
            .Order()
            .ToArray();

        // Drops the same number of ratios from both ends, as many as the confidence allows.
        var distribution = CountOrders(baseValues.Count, candidateValues.Count);
        var orders = distribution.Sum();
        double tail = 0;
        double confidence = 0;
        var drop = -1;
        while (drop + 1 < (ratios.Length + 1) / 2)
        {
            tail += distribution[drop + 1] / orders;
            if (1 - (2 * tail) < RequiredConfidence)
            {
                break;
            }

            confidence = 1 - (2 * tail);
            drop++;
        }

        return drop < 0
            ? null
            : new Change(
                ToPercent(Percentiles.Median(ratios)),
                ToPercent(ratios[drop]),
                ToPercent(ratios[^(drop + 1)]),
                confidence);
    }

    private static double ToPercent(double ratio) => (ratio - 1) * 100;

    private static double Ratio(double baseValue, double candidateValue) => (baseValue, candidateValue) switch
    {
        ( < 0, _) or (_, < 0) => throw new ArgumentOutOfRangeException(nameof(baseValue), "Only values from zero can be compared."),

        // Allocated bytes are often zero in both groups.
        (0, 0) => 1,
        (0, _) => double.PositiveInfinity,
        _ => candidateValue / baseValue,
    };

    /// <summary>
    /// Returns, for each value of the Mann-Whitney statistic, how many orders of the two groups give it.
    /// </summary>
    private static double[] CountOrders(int first, int second)
    {
        // counts[j][u] is the number for i values of the first group and j of the second. It follows
        // f(i, j, u) = f(i - 1, j, u - j) + f(i, j - 1, u), by looking at which group has the largest value.
        var counts = Enumerable.Range(0, second + 1).Select(_ => new double[(first * second) + 1]).ToArray();
        foreach (var row in counts)
        {
            row[0] = 1;
        }

        for (var i = 1; i <= first; i++)
        {
            for (var j = 1; j <= second; j++)
            {
                for (var u = first * second; u >= 0; u--)
                {
                    counts[j][u] = (u >= j ? counts[j][u - j] : 0) + counts[j - 1][u];
                }
            }
        }

        return counts[second];
    }
}
