using Route127.Bench.Common;

namespace Route127.Bench.Tests;

public class ResultComparerTests
{
    private static readonly double[] Base = [100, 101, 102, 103, 104];

    [Test]
    [Arguments(1.2, "better")]
    [Arguments(0.8, "**worse**")]
    [Arguments(1.001, "no clear difference")]
    public async Task Judges_throughput_where_more_is_better(double factor, string expected)
    {
        var report = ResultComparer.Compare(
            [.. Base.Select(value => CreateRun(value, Better.Higher))],
            [.. Base.Select(value => CreateRun(value * factor, Better.Higher))]);

        await Assert.That(RowOf(report)).EndsWith($"| {expected} |");
    }

    [Test]
    [Arguments(1.2, "**worse**")]
    [Arguments(0.8, "better")]
    public async Task Judges_latency_where_less_is_better(double factor, string expected)
    {
        var report = ResultComparer.Compare(
            [.. Base.Select(value => CreateRun(value, Better.Lower))],
            [.. Base.Select(value => CreateRun(value * factor, Better.Lower))]);

        await Assert.That(RowOf(report)).EndsWith($"| {expected} |");
    }

    [Test]
    public async Task Reports_the_medians_the_change_and_the_interval()
    {
        var report = ResultComparer.Compare(
            [.. Enumerable.Repeat(100.0, 5).Select(value => CreateRun(value, Better.Higher))],
            [.. new[] { 110.0, 111, 112, 113, 114 }.Select(value => CreateRun(value, Better.Higher))]);

        await Assert.That(RowOf(report)).IsEqualTo("| speed (x) | 100 | 112 | +12.0% | +10.0% to +14.0% | better |");
    }

    [Test]
    public async Task Says_when_there_are_too_few_runs()
    {
        var report = ResultComparer.Compare([CreateRun(1, Better.Higher)], [CreateRun(2, Better.Higher)]);

        await Assert.That(RowOf(report)).Contains("too few runs");
    }

    [Test]
    public async Task Reports_a_metric_without_a_value_as_not_measured()
    {
        var report = ResultComparer.Compare([CreateRun(null, Better.Lower)], [CreateRun(2, Better.Lower)]);

        await Assert.That(RowOf(report)).IsEqualTo("| speed (x) | n/a | 2 | n/a | n/a | not measured |");
    }

    [Test]
    public async Task Shows_a_metric_that_only_some_runs_have()
    {
        var speed = CreateRun(1, Better.Higher);
        BenchResult With(string name) => speed with { Metrics = [.. speed.Metrics, new Metric(name, "x", 2, Better.Lower)] };

        var report = ResultComparer.Compare([speed, With("late-base")], [speed, With("candidate-only")]);

        await Assert.That(report).Contains("| late-base (x) | 2 | n/a | n/a | n/a | not measured |");
        await Assert.That(report).Contains("| candidate-only (x) | n/a | 2 | n/a | n/a | not measured |");
        await Assert.That(RowOf(report)).Contains("too few runs");
    }

    [Test]
    public async Task Refuses_to_compare_a_container_with_the_process_of_the_benchmark()
    {
        var inContainer = CreateRun(1, Better.Higher);
        var inProcess = inContainer with { ServerMode = ServerModes.InProcessJit };

        await Assert.That(() => ResultComparer.Compare([inContainer], [inProcess])).Throws<InvalidDataException>();
    }

    [Test]
    public async Task Refuses_a_failed_run()
    {
        var run = CreateRun(1, Better.Higher);

        await Assert.That(() => ResultComparer.Compare([run], [run with { Failure = "1 message was lost" }]))
            .Throws<InvalidDataException>()
            .WithMessageContaining("1 message was lost");
    }

    [Test]
    public async Task Warns_about_different_huge_page_modes()
    {
        var run = CreateRun(1, Better.Higher);
        var other = run with { Environment = run.Environment with { TransparentHugePages = "madvise" } };

        await Assert.That(ResultComparer.Compare([run], [other])).Contains("Different transparent huge page modes: always; madvise");
    }

    [Test]
    [Arguments("route127-bench-sample:local", true)]
    [Arguments("ghcr.io/thomhurst/route127-azure:1.2.0", false)]
    public async Task Warns_about_another_image_but_not_another_version(string image, bool warns)
    {
        var run = CreateRun(1, Better.Higher);
        var azure = run with { Environment = run.Environment with { Image = "route127-azure:local" } };
        var other = run with { Environment = run.Environment with { Image = image } };

        await Assert.That(ResultComparer.Compare([azure], [other]).Contains("Different images", StringComparison.Ordinal)).IsEqualTo(warns);
    }

    [Test]
    public async Task Compares_result_files()
    {
        var runs = ResultComparer.ReadAll(Path.Combine(AppContext.BaseDirectory, "Samples"));

        await Assert.That(ResultComparer.Compare(runs, runs)).Contains("load throughput/peek-lock-complete");
    }

    [Test]
    public async Task Refuses_a_file_with_another_schema_version()
    {
        var path = Path.GetTempFileName();
        try
        {
            (CreateRun(1, Better.Higher) with { SchemaVersion = 2 }).Write(path);

            await Assert.That(() => BenchResult.Read(path)).Throws<InvalidDataException>().WithMessageContaining("schema version 2");
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Test]
    [Arguments("throughput", Better.Higher, 0.8, true)]
    [Arguments("throughput", Better.Higher, 0.92, false)]
    [Arguments("throughput", Better.Higher, 1.5, false)]
    [Arguments("latency-p99", Better.Lower, 1.2, true)]
    [Arguments("latency-p99", Better.Lower, 1.08, false)]
    [Arguments("latency-p99", Better.Lower, 0.5, false)]
    // The median is more than 10% worse, but the interval reaches into the allowed range.
    [Arguments("throughput", Better.Higher, 0.89, false)]
    [Arguments("latency-p50", Better.Lower, 1.11, false)]
    // These are reported and not judged.
    [Arguments("latency-max", Better.Lower, 2, false, true)]
    [Arguments("throughput", Better.Neither, 0.5, false, true)]
    public async Task Finds_a_regression_only_when_the_whole_interval_is_above_the_limit(
        string metric, Better better, double factor, bool isRegression, bool isIgnored = false)
    {
        BenchResult Run(double value) => CreateRun(value, better) with
        {
            Metrics = [new Metric(metric, "x", value, better), .. isIgnored ? new[] { new Metric("latency-p90", "us", 1, Better.Lower) } : []],
        };

        var regressions = ResultComparer.FindRegressions([.. Base.Select(Run)], [.. Base.Select(value => Run(value * factor))], 10);

        await Assert.That(regressions.Count).IsEqualTo(isRegression ? 1 : 0);
        if (isRegression)
        {
            await Assert.That(regressions[0]).StartsWith($"{metric} changed by ");
        }
    }

    [Test]
    public async Task Does_not_pass_what_it_cannot_judge()
    {
        BenchResult Run(string scenario, string metric, double? value) =>
            CreateRun(1, Better.Higher) with { Scenario = scenario, Parameters = new() { ["client"] = "raw" }, Metrics = [new Metric(metric, "x", value, Better.Higher)] };
        BenchResult[] few = [Run("few", "throughput", 1), Run("other", "speed", 1)];

        var problems = ResultComparer.FindRegressions([.. few, Run("removed", "throughput", 1)], [.. few, Run("added", "throughput", 1)], 10);

        await Assert.That(string.Join("\n", problems)).IsEqualTo(
            """
            Not compared, base only: load removed, container-native-aot, client=raw
            Not compared, candidate only: load added, container-native-aot, client=raw
            Too few values of throughput to compare: load few, container-native-aot, client=raw
            No throughput or latency to compare: load other, container-native-aot, client=raw
            """);
    }

    private static string RowOf(string report) => report.Split('\n').Single(line => line.StartsWith("| speed", StringComparison.Ordinal));

    private static BenchResult CreateRun(double? value, Better better) => new()
    {
        SchemaVersion = BenchResult.CurrentSchemaVersion,
        Tool = "load",
        Scenario = "test",
        ServerMode = ServerModes.ContainerNativeAot,
        StartedAt = DateTimeOffset.UnixEpoch,
        Failure = null,
        Environment = new EnvironmentFacts { TransparentHugePages = "always" },
        Parameters = [],
        Metrics = [new Metric("speed", "x", value, better)],
    };
}
