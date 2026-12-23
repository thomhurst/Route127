using System.Globalization;
using System.Text.Json;
using Route127.Bench.Common;

namespace Route127.Bench.Footprint;

/// <summary>Measures how much memory one server needs while clients keep its memory budget full.</summary>
internal static class FullBudgetRun
{
    public static async Task<BenchResult> MeasureAsync(ServerContainer server, FullBudgetOptions options, CancellationToken cancellationToken)
    {
        var startedAt = TimeProvider.System.GetUtcNow();
        var environment = await FootprintRun.ReadEnvironmentAsync(server, cancellationToken);

        FullBudgetReading? reading = null;
        string? failure = null;
        try
        {
            reading = JsonSerializer.Deserialize(
                await FootprintRun.RunProbeAsync(
                    server, "full-budget", ["--options", JsonSerializer.Serialize(options, FullBudgetJson.Default.FullBudgetOptions)], cancellationToken),
                FullBudgetJson.Default.FullBudgetReading)!;
        }
        catch (InvalidOperationException exception)
        {
            // A server that does not survive is a result too, for example with a budget that is too large.
            failure = Shorten(exception.Message);
        }

        return new BenchResult
        {
            SchemaVersion = BenchResult.CurrentSchemaVersion,
            Tool = "footprint",
            Scenario = "full-budget",
            ServerMode = server.Image.ServerMode,
            StartedAt = startedAt,
            Failure = failure,
            Environment = environment,
            Parameters = new(StringComparer.Ordinal)
            {
                ["durationSeconds"] = options.Duration.TotalSeconds.ToString(CultureInfo.InvariantCulture),
                ["load"] = options.Load.ToString().ToLowerInvariant(),
            },
            Metrics = reading is null ? [] :
            [
                new Metric("peak-rss", "bytes", reading.PeakRssBytes, Better.Lower),
                new Metric("peak-cgroup", "bytes", reading.PeakCgroupBytes, Better.Lower, NoteFor(reading.PeakCgroupBytes)),
                new Metric("limit-hits", "count", reading.LimitHits, Better.Lower, NoteFor(reading.LimitHits)),
                new Metric("held-at-first-refusal", "messages", reading.HeldAtFirstRefusal, Better.Higher),
                new Metric("accepted", "messages", reading.Accepted, Better.Neither),
                new Metric("received", "messages", reading.Received, Better.Neither),
                new Metric("refusals", "count", reading.Refusals, Better.Neither),
            ],
        };
    }

    /// <summary>Keeps the error of the client, the state of the server and what the server logged as an error, without stack traces.</summary>
    internal static string Shorten(string message)
    {
        const int longest = 400;
        var lines = message.Split('\n', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
        return string.Join(' ', lines
            .Where((line, index) => index == 0
                || line.StartsWith("The server container is", StringComparison.Ordinal)
                || line.Contains(" Error ", StringComparison.Ordinal)
                || line.Contains(" Critical ", StringComparison.Ordinal)
                || line.Contains("OutOfMemory", StringComparison.Ordinal))
            .Select(line => line.Length <= longest ? line : $"{line[..longest]}..."));
    }

    private static string? NoteFor(long? value) =>
        value is null ? "The cgroup of the server is not readable. This needs cgroup version 2 and Linux 5.19." : null;
}
