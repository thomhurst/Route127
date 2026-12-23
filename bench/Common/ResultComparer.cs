using System.Globalization;
using System.Text;

namespace Route127.Bench.Common;

/// <summary>Compares two sets of result files and writes a Markdown table.</summary>
public static class ResultComparer
{
    /// <summary>Reads one result file, or every result file in a directory.</summary>
    public static IReadOnlyList<BenchResult> ReadAll(string path)
    {
        string[] files = Directory.Exists(path)
            ? [.. Directory.EnumerateFiles(path, "*.json", SearchOption.AllDirectories).Order(StringComparer.Ordinal)]
            : [path];

        return files.Length == 0
            ? throw new InvalidDataException($"{path} contains no JSON files.")
            : [.. files.Select(BenchResult.Read)];
    }

    /// <summary>
    /// The metrics that <see cref="FindRegressions"/> judges. The highest percentiles, the maximum and the CPU use vary too
    /// much between runs of one version, or say too little about speed, to fail a change.
    /// </summary>
    private static readonly string[] SpeedMetrics = ["throughput", "latency-p50", "latency-p90", "latency-p99"];

    /// <exception cref="InvalidDataException">The two sets have no comparable runs, or contain a failed run.</exception>
    public static string Compare(IReadOnlyList<BenchResult> baseRuns, IReadOnlyList<BenchResult> candidateRuns)
    {
        var (baseGroups, candidateGroups, shared) = Match(baseRuns, candidateRuns);

        var report = new StringBuilder();
        foreach (var key in shared)
        {
            AppendGroup(report, key, baseGroups[key], candidateGroups[key]);
        }

        var unmatched = FindUnmatched(baseGroups.Keys, candidateGroups.Keys);
        if (unmatched.Length > 0)
        {
            report.Append("Not compared:\n\n").Append(ListKeys(unmatched)).Append("\n\n");
        }

        report.Append(CultureInfo.InvariantCulture, $"Change is the median of all candidate/base ratios. The interval has at least {RankInterval.RequiredConfidence:0%} confidence and comes from the Mann-Whitney test.\n");
        return report.ToString();
    }

    /// <summary>
    /// Returns a line for each throughput or latency whose whole interval is more than <paramref name="allowedPercent"/>
    /// worse than the base. What could not be judged is also returned, so that a missing measurement never passes.
    /// </summary>
    /// <exception cref="InvalidDataException">The two sets have no comparable runs, or contain a failed run.</exception>
    public static IReadOnlyList<string> FindRegressions(
        IReadOnlyList<BenchResult> baseRuns, IReadOnlyList<BenchResult> candidateRuns, double allowedPercent)
    {
        var (baseGroups, candidateGroups, shared) = Match(baseRuns, candidateRuns);
        var problems = FindUnmatched(baseGroups.Keys, candidateGroups.Keys).Select(key => $"Not compared, {key}").ToList();
        foreach (var key in shared)
        {
            var metrics = baseGroups[key].Concat(candidateGroups[key])
                .SelectMany(run => run.Metrics)
                .Where(metric => metric.Better != Better.Neither && SpeedMetrics.Contains(metric.Name))
                .DistinctBy(metric => metric.Name)
                .ToArray();
            if (metrics.Length == 0)
            {
                problems.Add($"No throughput or latency to compare: {key}");
            }

            foreach (var metric in metrics)
            {
                var change = CalculateChange(ValuesOf(baseGroups[key], metric.Name), ValuesOf(candidateGroups[key], metric.Name));
                if (change is null)
                {
                    problems.Add($"Too few values of {metric.Name} to compare: {key}");
                }
                else if (metric.Better == Better.Higher ? change.HighPercent < -allowedPercent : change.LowPercent > allowedPercent)
                {
                    problems.Add($"{metric.Name} changed by {FormatPercent(change.Percent)} ({FormatPercent(change.LowPercent)} to {FormatPercent(change.HighPercent)}): {key}");
                }
            }
        }

        return problems;
    }

    private static (Dictionary<string, BenchResult[]> Base, Dictionary<string, BenchResult[]> Candidate, string[] Shared) Match(
        IReadOnlyList<BenchResult> baseRuns, IReadOnlyList<BenchResult> candidateRuns)
    {
        if (baseRuns.Concat(candidateRuns).FirstOrDefault(run => run.Failure is not null) is { } failed)
        {
            throw new InvalidDataException(
                $"The {failed.Scenario} run of {failed.StartedAt:u} failed, so its numbers mean nothing: {failed.Failure}");
        }

        var baseGroups = baseRuns.GroupBy(KeyOf).ToDictionary(group => group.Key, group => group.ToArray());
        var candidateGroups = candidateRuns.GroupBy(KeyOf).ToDictionary(group => group.Key, group => group.ToArray());
        var shared = baseGroups.Keys.Where(candidateGroups.ContainsKey).ToArray();
        if (shared.Length == 0)
        {
            throw new InvalidDataException(
                "The two sets have no runs in common. Runs are comparable only when the tool, scenario, server mode and all parameters are the same.\n"
                + $"Base:\n{ListKeys(baseGroups.Keys)}\nCandidate:\n{ListKeys(candidateGroups.Keys)}");
        }

        return (baseGroups, candidateGroups, shared);
    }

    private static string[] FindUnmatched(IReadOnlyCollection<string> baseKeys, IReadOnlyCollection<string> candidateKeys) =>
    [
        .. baseKeys.Except(candidateKeys).Select(key => $"base only: {key}"),
        .. candidateKeys.Except(baseKeys).Select(key => $"candidate only: {key}"),
    ];

    private static void AppendGroup(StringBuilder report, string key, BenchResult[] baseRuns, BenchResult[] candidateRuns)
    {
        report.Append(CultureInfo.InvariantCulture, $"### {key}\n\n");
        report.Append(CultureInfo.InvariantCulture, $"Runs: {baseRuns.Length} base, {candidateRuns.Length} candidate\n\n");

        foreach (var warning in FindEnvironmentDifferences([.. baseRuns, .. candidateRuns]))
        {
            report.Append(CultureInfo.InvariantCulture, $"> **Different {warning}.** This can explain a change by itself.\n\n");
        }

        report.Append("| Metric | Base | Candidate | Change | Interval | Result |\n|---|---:|---:|---:|---:|---|\n");

        // Runs of the micro benchmarks can have different metrics, because a filter chooses the benchmarks.
        var metrics = baseRuns.Concat(candidateRuns)
            .SelectMany(run => run.Metrics)
            .Where(metric => metric.Better != Better.Neither)
            .DistinctBy(metric => metric.Name);
        foreach (var metric in metrics)
        {
            var baseValues = ValuesOf(baseRuns, metric.Name);
            var candidateValues = ValuesOf(candidateRuns, metric.Name);
            report.Append(CultureInfo.InvariantCulture, $"| {metric.Name} ({metric.Unit}) | {FormatMedian(baseValues)} | {FormatMedian(candidateValues)} | ");

            var change = CalculateChange(baseValues, candidateValues);
            report.Append(change is null
                ? $"n/a | n/a | {(baseValues.Length == 0 || candidateValues.Length == 0 ? "not measured" : "too few runs, use at least 4 of each")} |\n"
                : $"{FormatPercent(change.Percent)} | {FormatPercent(change.LowPercent)} to {FormatPercent(change.HighPercent)} | {Describe(change, metric.Better)} |\n");
        }

        report.Append('\n');
    }

    private static string Describe(Change change, Better better)
    {
        if (change.LowPercent <= 0 && change.HighPercent >= 0)
        {
            return "no clear difference";
        }

        return change.LowPercent > 0 == (better == Better.Higher) ? "better" : "**worse**";
    }

    private static Change? CalculateChange(double[] baseValues, double[] candidateValues) =>
        baseValues.Length == 0 || candidateValues.Length == 0 ? null : RankInterval.Calculate(baseValues, candidateValues);

    private static double[] ValuesOf(BenchResult[] runs, string metric) =>
        [.. runs.SelectMany(run => run.Metrics).Where(item => item.Name == metric).Select(item => item.Value).OfType<double>()];

    private static string FormatMedian(double[] values) => values.Length == 0
        ? "n/a"
        : Percentiles.Median(values).ToString("#,0.###", CultureInfo.InvariantCulture);

    private static string FormatPercent(double percent) => double.IsInfinity(percent)
        ? "from zero"
        : percent.ToString("+0.0'%';-0.0'%';0.0'%'", CultureInfo.InvariantCulture);

    private static string KeyOf(BenchResult run) =>
        $"{run.Tool} {run.Scenario}, {run.ServerMode}, {string.Join(" ", run.Parameters.Select(item => $"{item.Key}={item.Value}"))}";

    private static string ListKeys(IEnumerable<string> keys) => string.Join("\n", keys.Select(key => $"- {key}"));

    /// <summary>Removes the registry, tag and digest, because two versions of one image differ in those.</summary>
    private static string? ImageNameOf(string? image) => image?.Split('@')[0].Split('/')[^1].Split(':')[0];

    private static IEnumerable<string> FindEnvironmentDifferences(BenchResult[] runs)
    {
        (string Name, Func<EnvironmentFacts, string?> Read)[] facts =
        [
            ("images", facts => ImageNameOf(facts.Image)),
            ("runners", facts => facts.Runner),
            ("CPU models", facts => facts.CpuModel),
            ("CPU counts", facts => facts.CpuCount?.ToString(CultureInfo.InvariantCulture)),
            ("architectures", facts => facts.Architecture),
            ("kernels", facts => facts.Kernel),
            ("Docker versions", facts => facts.DockerVersion),
            ("transparent huge page modes", facts => facts.TransparentHugePages),
            ("container limits", facts => facts.ContainerLimits?.ToString()),
            ("server .NET versions", facts => facts.ServerDotnetVersion),
            ("server garbage collector modes", facts => facts.ServerGcMode),
            ("server environment variables", facts => facts.ServerEnvironment),
            ("transports", facts => facts.Transport),
            ("tool .NET versions", facts => facts.ToolDotnetVersion),
            ("tool garbage collector modes", facts => facts.ToolGcMode),
        ];

        return from fact in facts
               let values = runs.Select(run => fact.Read(run.Environment) ?? "unknown").Distinct().ToArray()
               where values.Length > 1
               select $"{fact.Name}: {string.Join("; ", values)}";
    }
}
