using Route127.Bench.Common;

namespace Route127.Bench.Tests;

public class RankIntervalTests
{
    [Test]
    public async Task Five_runs_of_each_drop_the_two_most_extreme_ratios_on_both_sides()
    {
        // The critical value of the two-sided Mann-Whitney test at 5% is 2 for groups of five, so the interval goes from
        // the third ratio to the third from the end. The probability of a more extreme order is 4/252 on each side.
        double[] ones = [1, 1, 1, 1, 1];
        double[] candidate = [1.01, 1.02, 1.03, 1.04, 1.05];

        var change = RankInterval.Calculate(ones, candidate)!;

        await Assert.That(change.Percent).IsEqualTo(3).Within(1e-9);
        await Assert.That(change.LowPercent).IsEqualTo(1).Within(1e-9);
        await Assert.That(change.HighPercent).IsEqualTo(5).Within(1e-9);
        await Assert.That(change.Confidence).IsEqualTo(1 - (2 * 4 / 252.0)).Within(1e-9);
    }

    [Test]
    public async Task Three_runs_of_each_are_too_few()
    {
        await Assert.That(RankInterval.Calculate([1, 2, 3], [4, 5, 6])).IsNull();
    }

    [Test]
    public async Task Four_runs_of_each_are_enough()
    {
        await Assert.That(RankInterval.Calculate([1, 2, 3, 4], [5, 6, 7, 8])!.Confidence).IsEqualTo(1 - (2 / 70.0)).Within(1e-9);
    }

    [Test]
    public async Task Nothing_allocated_in_both_groups_is_no_change()
    {
        var change = RankInterval.Calculate([0, 0, 0, 0], [0, 0, 0, 0])!;

        await Assert.That((change.LowPercent, change.Percent, change.HighPercent)).IsEqualTo((0, 0, 0));
    }

    [Test]
    public async Task A_new_allocation_is_an_unlimited_increase()
    {
        await Assert.That(RankInterval.Calculate([0, 0, 0, 0], [24, 24, 24, 24])!.LowPercent).IsEqualTo(double.PositiveInfinity);
    }
}
