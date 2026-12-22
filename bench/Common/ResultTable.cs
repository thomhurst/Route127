using System.Globalization;
using System.Text;

namespace Route127.Bench.Common;

public static class ResultTable
{
    /// <summary>Formats one result as a Markdown table, for the console and for the summary of a CI job.</summary>
    public static string Format(BenchResult result)
    {
        var environment = result.Environment;
        var table = new StringBuilder();
        table.Append(CultureInfo.InvariantCulture, $"### {result.Tool}: {result.Scenario} ({result.ServerMode})\n\n");
        table.Append(CultureInfo.InvariantCulture, $"{environment.Runner}; {environment.CpuModel}, {environment.CpuCount} CPUs, {environment.Architecture}; huge pages {environment.TransparentHugePages ?? "unknown"}; image {environment.Image ?? "none"}\n\n");
        if (result.Failure is not null)
        {
            table.Append(CultureInfo.InvariantCulture, $"**The run failed, so the numbers mean nothing: {result.Failure}**\n\n");
        }

        table.Append("| Metric | Value | Note |\n|---|---:|---|\n");
        foreach (var metric in result.Metrics)
        {
            var value = metric.Value is { } number
                ? $"{number.ToString("#,0.###", CultureInfo.InvariantCulture)} {metric.Unit}"
                : "null";
            table.Append(CultureInfo.InvariantCulture, $"| {metric.Name} | {value} | {metric.Note?.Replace("|", "\\|", StringComparison.Ordinal)} |\n");
        }

        return table.Append('\n').ToString();
    }
}
