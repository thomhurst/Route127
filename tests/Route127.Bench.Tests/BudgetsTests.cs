using Route127.Bench.Common;

namespace Route127.Bench.Tests;

/// <summary>Compares results with the budgets that the nightly run uses.</summary>
public class BudgetsTests
{
    private static readonly IReadOnlyList<RunBudget> Stored = Budgets.Read(Path.Combine(AppContext.BaseDirectory, "budgets.json"));

    /// <summary>
    /// The five rounds of the workflow run 51236088086. The memory after the drain is the highest of run 51246473259,
    /// because the server did not give memory back in the first one.
    /// </summary>
    private static readonly Dictionary<string, double[][]> FirstRounds = new()
    {
        ["x64"] =
        [
            [30.29, 182.1878, 140726272, 20_400_000, 254.3, 399.9, 96134.4, 92265.2, 70496.6],
            [24.997, 161.212, 141017088, 20_400_000, 227.1, 334.3, 103500.4, 94023.2, 68382.3],
            [26.909, 171.1019, 140517376, 20_400_000, 243.1, 409.5, 100729.3, 96052.8, 76502.4],
            [21.645, 129.9122, 140300288, 20_400_000, 230.3, 659.1, 135810.0, 129050.5, 101570.6],
            [27.98, 185.1821, 140615680, 20_400_000, 247.9, 947.1, 100303.5, 85845.3, 67609.5],
        ],
        ["arm64"] =
        [
            [21.341, 144.2068, 142372864, 22_200_000, 334.3, 524.7, 72137.9, 71692.7, 38146.6],
            [21.266, 138.5242, 143892480, 22_200_000, 323.1, 521.5, 72149.7, 75056.3, 40011.2],
            [20.601, 130.6194, 142430208, 22_200_000, 311.9, 531.1, 72917.4, 73174.9, 40282.1],
            [21.624, 142.102, 142393344, 22_200_000, 307.1, 511.9, 72548.5, 75849.5, 39210.4],
            [23.079, 150.8801, 142405632, 22_200_000, 340.7, 537.5, 68995.6, 73095.8, 35919.3],
        ],
    };

    /// <summary>
    /// The five rounds of the later workflow run 51328196789, which the budgets come from. One amd64 machine had a slower
    /// processor than all machines of the first run.
    /// </summary>
    private static readonly Dictionary<string, double[][]> LaterRounds = new()
    {
        ["x64"] =
        [
            [22.807, 132.564, 157523968, 24817664, 200.7, 569.5, 172669.0, 134937.9, 102327.4],
            [23.545, 129.981, 157429760, 24838144, 181.5, 572.7, 177390.4, 135685.2, 97503.8],
            [22.875, 123.359, 157491200, 24936448, 149.5, 367.9, 169598.2, 136099.8, 92637.0],
            [24.085, 131.608, 157573120, 24899584, 186.3, 585.5, 182235.1, 138486.9, 105051.3],
            [35.988, 218.187, 159117312, 24875008, 316.7, 447.9, 78694.1, 62435.5, 38973.1],
        ],
        ["arm64"] =
        [
            [16.495, 97.3396, 158781440, 26075136, 147.9, 236.7, 154502.5, 151877.1, 99001.5],
            [22.289, 145.123, 159817728, 25948160, 347.1, 566.3, 84653.6, 79634.3, 36152.8],
            [25.605, 164.198, 159498240, 26009600, 407.9, 550.3, 78742.5, 74154.0, 33984.0],
            [23.466, 139.946, 159883264, 25976832, 355.1, 479.9, 82964.3, 79717.4, 38996.5],
            [22.15, 146.734, 159719424, 26075136, 387.1, 499.1, 87403.7, 81496.0, 34364.0],
        ],
    };

    public static IEnumerable<(string Architecture, int Metric)> StoredMetrics() =>
        from architecture in LaterRounds.Keys
        from metric in Enumerable.Range(0, Stored.Sum(budget => budget.Metrics.Count))
        select (architecture, metric);

    [Test]
    [Arguments("x64")]
    [Arguments("arm64")]
    public async Task Every_measured_round_passes(string architecture)
    {
        foreach (var round in FirstRounds[architecture].Concat(LaterRounds[architecture]))
        {
            var check = Budgets.Check(Stored, Results(architecture, round));

            await Assert.That(check.Passed).IsTrue().Because(check.Format());
            await Assert.That(check.Comparisons.Count).IsEqualTo(round.Length);
        }
    }

    [Test]
    public async Task A_value_within_the_allowance_passes_and_says_so()
    {
        var limit = Stored[^1].Metrics[0].Limits["x64"];

        var check = Budgets.Check([Stored[^1]], [Result(Stored[^1], "x64", [limit.Budget - 1])]);

        await Assert.That(check.Passed).IsTrue();
        await Assert.That(check.Format()).Contains("outside the budget but within the allowance");
    }

    [Test]
    [MethodDataSource(nameof(StoredMetrics))]
    public async Task Only_a_value_outside_its_allowance_is_a_miss(string architecture, int metric)
    {
        // The budgets themselves pass, which gives the direction of each metric.
        var budgets = Stored.SelectMany(budget => budget.Metrics).Select(budget => budget.Limits[architecture].Budget).ToArray();
        var limits = Budgets.Check(Stored, Results(architecture, budgets)).Comparisons
            .Select(comparison => comparison.WorstAllowed!.Value).ToArray();
        var name = Stored.SelectMany(budget => budget.Metrics).ElementAt(metric).Name;

        // A value exactly on the limit is within it.
        await Assert.That(Budgets.Check(Stored, Results(architecture, limits)).Passed).IsTrue();

        limits[metric] *= name == "throughput" ? 0.999 : 1.001;
        var check = Budgets.Check(Stored, Results(architecture, limits));

        await Assert.That(check.Passed).IsFalse();
        await Assert.That(check.Comparisons.Index().Where(item => !item.Item.Passed).Select(item => item.Index)).IsEquivalentTo([metric]);
        await Assert.That(check.Comparisons[metric].IsMiss).IsTrue();
        await Assert.That(check.Format()).Contains("**MISSED.**");
    }

    [Test]
    public async Task The_median_of_the_runs_is_compared()
    {
        var limit = Stored[^1].Metrics[0].Limits["x64"].Budget;

        await Assert.That(Check(limit * 0.4, limit, limit * 2).Passed).IsTrue();
        await Assert.That(Check(limit * 0.4, limit * 0.5, limit * 2).Passed).IsFalse();

        static BudgetCheck Check(params double[] values) =>
            Budgets.Check([Stored[^1]], [.. values.Select(value => Result(Stored[^1], "x64", [value]))]);
    }

    [Test]
    public async Task A_value_that_was_not_measured_fails_and_gives_the_reason()
    {
        var budget = Stored[0];
        var result = Result(budget, "x64", [1, 1, 1, 1]);
        result = result with
        {
            Metrics = [result.Metrics[0] with { Value = null, Note = "The probe saw nothing." }, .. result.Metrics.Skip(2)],
        };

        var check = Budgets.Check([budget], [result]);

        await Assert.That(check.Comparisons.Select(comparison => comparison.Passed)).IsEquivalentTo([false, false, true, true]);
        await Assert.That(check.Format()).Contains("**NOT MEASURED.** A run has no value. The probe saw nothing.");
    }

    [Test]
    public async Task A_run_that_is_missing_fails_without_hiding_the_others()
    {
        var check = Budgets.Check(Stored, [Result(Stored[0], "arm64", [1, 1, 1, 1])]);

        await Assert.That(check.Comparisons.Take(4).All(comparison => comparison.Passed)).IsTrue();
        await Assert.That(check.Comparisons.Skip(4).Any(comparison => comparison.Passed)).IsFalse();
        await Assert.That(check.Format()).Contains("There is no result of latency/peek-lock-complete.");
    }

    [Test]
    public async Task A_failed_run_fails_even_when_its_numbers_are_good()
    {
        var good = Result(Stored[^1], "x64", [1_000_000]);

        var check = Budgets.Check([Stored[^1]], [good, good with { Failure = "A message was lost." }]);

        await Assert.That(check.Passed).IsFalse();
        await Assert.That(check.Format()).Contains("A run failed: A message was lost.");
    }

    [Test]
    public async Task A_run_with_other_settings_is_not_compared_and_names_them()
    {
        var good = Result(Stored[^1], "x64", [1_000_000]);
        var longer = good with { Parameters = new(good.Parameters, StringComparer.Ordinal) { ["durationSeconds"] = "30" } };
        var limited = good with { Environment = good.Environment with { ContainerLimits = new ContainerLimits(1, "512m") } };
        var extra = good with { Parameters = new(good.Parameters, StringComparer.Ordinal) { ["held"] = "5" } };
        var jit = good with { ServerMode = ServerModes.ContainerJit };
        var tls = good with { Environment = good.Environment with { Transport = "tls" } };

        await AssertRefusedAsync(longer, "durationSeconds is 30 and not 10");
        await AssertRefusedAsync(limited, "server CPUs is 1 and not 4");
        await AssertRefusedAsync(extra, "held is 5 and not unset");
        await AssertRefusedAsync(jit, "server mode is container-jit and not container-native-aot");
        await AssertRefusedAsync(tls, "transport is tls and not tcp");

        static async Task AssertRefusedAsync(BenchResult result, string reason)
        {
            var check = Budgets.Check([Stored[^1]], [result]);
            await Assert.That(check.Passed).IsFalse();
            await Assert.That(check.Format()).Contains(reason);
        }
    }

    [Test]
    public async Task Memory_with_another_huge_page_setting_is_not_compared()
    {
        var result = Result(Stored[0], "x64", [1, 1, 1, 1]);
        result = result with { Environment = result.Environment with { TransparentHugePages = "always" } };

        await Assert.That(Budgets.Check([Stored[0]], [result]).Format()).Contains("transparent huge pages is always and not madvise");
    }

    [Test]
    public async Task A_value_in_another_unit_fails()
    {
        var result = Result(Stored[^1], "x64", [1_000_000]);
        result = result with { Metrics = [result.Metrics[0] with { Unit = "MB/s" }] };

        await Assert.That(Budgets.Check([Stored[^1]], [result]).Format()).Contains("cannot be compared with a budget in messages/s");
    }

    [Test]
    public async Task An_architecture_without_budgets_fails()
    {
        await Assert.That(Budgets.Check([Stored[^1]], [Result(Stored[^1], "s390x", [1_000_000])]).Passed).IsFalse();
    }

    [Test]
    public async Task Results_of_two_architectures_or_none_are_an_error()
    {
        await Assert.That(() => Budgets.Check(Stored, [])).Throws<InvalidDataException>();
        await Assert.That(() => Budgets.Check(Stored, [Result(Stored[^1], "x64", [1]), Result(Stored[^1], "arm64", [1])])).Throws<InvalidDataException>();
    }

    [Test]
    public async Task The_command_fails_for_a_miss_and_for_a_missing_file()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var footprint = Path.Combine(directory.FullName, "footprint.json");
            var load = Path.Combine(directory.FullName, "load");
            string[] check = ["check", footprint, load, "--budgets", Path.Combine(AppContext.BaseDirectory, "budgets.json")];
            var results = Results("x64", LaterRounds["x64"][0]);
            foreach (var (index, result) in results.Skip(1).Index())
            {
                result.Write(Path.Combine(load, $"{index}.json"));
            }

            await Assert.That(await Load.Program.Main(check)).IsEqualTo(1);

            results[0].Write(footprint);
            await Assert.That(await Load.Program.Main(check)).IsEqualTo(0);

            Result(Stored[0], "x64", [1, 1, 1, 29_000_000]).Write(footprint);
            await Assert.That(await Load.Program.Main(check)).IsEqualTo(1);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    /// <summary>One result for each run, with the values in the order of the file with budgets.</summary>
    private static BenchResult[] Results(string architecture, double[] values)
    {
        var remaining = new Queue<double>(values);
        return [.. Stored.Select(budget => Result(budget, architecture, [.. budget.Metrics.Select(_ => remaining.Dequeue())]))];
    }

    private static BenchResult Result(RunBudget budget, string architecture, double[] values) => new()
    {
        SchemaVersion = BenchResult.CurrentSchemaVersion,
        Tool = budget.Scenario == "footprint" ? "footprint" : "load",
        Scenario = budget.Scenario,
        ServerMode = ServerModes.ContainerNativeAot,
        StartedAt = DateTimeOffset.UnixEpoch,
        Failure = null,
        Environment = new EnvironmentFacts
        {
            Architecture = architecture,
            ContainerLimits = budget.Server,
            Transport = "tcp",
            TransparentHugePages = "madvise",
        },
        Parameters = new(budget.Parameters, StringComparer.Ordinal),
        Metrics =
        [
            .. budget.Metrics.Zip(values, (metric, value) =>
                new Metric(metric.Name, metric.Unit, value, metric.Name == "throughput" ? Better.Higher : Better.Lower)),
        ],
    };
}
