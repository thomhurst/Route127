using System.Globalization;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Exporters;
using BenchmarkDotNet.Helpers;
using BenchmarkDotNet.Loggers;
using BenchmarkDotNet.Reports;
using Route127.Bench.Common;
using Metric = Route127.Bench.Common.Metric;

namespace Route127.Bench.Micro;

/// <summary>
/// Writes the results in the format of the other tools, so that the compare command can read them. The normal runtime
/// and Native AOT get a file each, because they are never compared with each other.
/// </summary>
internal sealed class ResultExporter(EnvironmentFacts environment, DateTimeOffset startedAt)
{
    public IReadOnlyList<BenchResult> Export(IReadOnlyList<Summary> summaries)
    {
        var results = summaries
            .SelectMany(summary => summary.Reports)
            .GroupBy(report => report.BenchmarkCase.Job.Id)
            .Select(reports => (Directory: ArtifactsDirectoryOf(reports.First()), Result: CreateResult(reports)))
            .ToArray();

        foreach (var (directory, result) in results)
        {
            result.Write(Path.Combine(directory, $"micro-{result.ServerMode}-{startedAt:yyyyMMdd-HHmmss}.json"));
        }

        return [.. results.Select(item => item.Result)];
    }

    // BenchmarkDotNet applies --artifacts to its own copy of the configuration, which only the benchmark cases carry.
    private static string ArtifactsDirectoryOf(BenchmarkReport report) =>
        report.BenchmarkCase.Config.ArtifactsPath ?? DefaultConfig.Instance.ArtifactsPath!;

    private BenchResult CreateResult(IGrouping<string, BenchmarkReport> reports)
    {
        var failed = reports.Where(report => !report.Success || report.ResultStatistics is null).Select(NameOf).ToArray();
        return new BenchResult
        {
            SchemaVersion = BenchResult.CurrentSchemaVersion,
            Tool = "micro",
            Scenario = "micro",
            ServerMode = reports.Key,
            StartedAt = startedAt,
            Failure = failed.Length == 0 ? null : $"These benchmarks failed: {string.Join(", ", failed)}",
            Environment = environment,
            Parameters = new(StringComparer.Ordinal),
            Metrics = [.. reports.Where(report => report.ResultStatistics is not null).SelectMany(CreateMetrics)],
        };
    }

    private static IEnumerable<Metric> CreateMetrics(BenchmarkReport report)
    {
        var name = NameOf(report);
        yield return new Metric($"{name}/mean", "ns", report.ResultStatistics!.Mean, Better.Lower);
        yield return new Metric($"{name}/allocated", "bytes/op", report.GcStats.GetBytesAllocatedPerOperation(report.BenchmarkCase), Better.Lower);
    }

    private static string NameOf(BenchmarkReport report)
    {
        var descriptor = report.BenchmarkCase.Descriptor;
        var parameters = report.BenchmarkCase.Parameters.DisplayInfo;
        return string.Create(CultureInfo.InvariantCulture, $"{descriptor.Type.Name}.{descriptor.WorkloadMethod.Name}{parameters}");
    }
}
