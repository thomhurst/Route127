using System.Globalization;
using System.Text.RegularExpressions;
using Route127.Bench.Common;

namespace Route127.Bench.Footprint;

/// <summary>Measures how long the server stands still when it gives memory back after a load peak, and how much it gives back.</summary>
internal static partial class PauseRun
{
    public static async Task<BenchResult> MeasureAsync(
        ServerContainer server, FootprintOptions options, Action<string> log, CancellationToken cancellationToken)
    {
        var startedAt = TimeProvider.System.GetUtcNow();
        var environment = await FootprintRun.ReadEnvironmentAsync(server, cancellationToken);

        log($"Sending {options.Messages} messages, and receiving all but {options.KeptMessages}");
        var serverLog = "";
        var rows = await FootprintRun.MeasureMemoryAsync(
            server, MemoryPhase.Pause, options, cancellationToken, async name => serverLog = await Docker.RunAsync(["logs", name], cancellationToken));
        var pause = ToPause(FindPauses(serverLog));

        return new BenchResult
        {
            SchemaVersion = BenchResult.CurrentSchemaVersion,
            Tool = "footprint",
            Scenario = "pause",
            ServerMode = server.Image.ServerMode,
            StartedAt = startedAt,
            Failure = null,
            Environment = environment,
            Parameters = new(StringComparer.Ordinal)
            {
                ["drainSettleSeconds"] = FootprintRun.Format(options.DrainSettle.TotalSeconds),
                ["entity"] = options.Queue,
                ["keptMessages"] = FootprintRun.Format(options.KeptMessages),
                ["messageBytes"] = FootprintRun.Format(options.MessageBytes),
                ["messages"] = FootprintRun.Format(options.Messages),
            },
            Metrics =
            [
                pause,
                ToLongestRequest(rows[^1], pause.Value),
                .. rows.SelectMany(FootprintRun.ToMetrics),
            ],
        };
    }

    /// <summary>Returns the milliseconds of each collection in the log of the server.</summary>
    internal static double[] FindPauses(string log) =>
        [.. PauseLine().Matches(log).Select(match => double.Parse(match.Groups[1].Value, CultureInfo.InvariantCulture))];

    internal static Metric ToPause(double[] pauses) => new(
        "pause", "ms", pauses is [var pause] ? pause : null, Better.Lower,
        pauses.Length == 1 ? null : $"The server logged {pauses.Length} collections instead of one.");

    /// <summary>Adds a note when the logged collection does not explain the wait, because it can then be too short.</summary>
    internal static Metric ToLongestRequest(MemoryRow row, double? pause) => new(
        "longest-request", "ms", row.LongestRequestMilliseconds, Better.Lower,
        row.Note ?? (row.LongestRequestMilliseconds - pause > PauseProbe.Interval.TotalMilliseconds
            ? "Much longer than the logged collection. If another collection came first, the logged one had less to do."
            : null));

    // MemoryGivenBack in src/Route127.Azure.Broker/BrokerLog.cs.
    [GeneratedRegex(@"Gave memory back after a load peak, which stopped the server for ([0-9.]+) ms\.")]
    private static partial Regex PauseLine();
}
