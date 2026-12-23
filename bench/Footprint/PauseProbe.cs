using System.Diagnostics;
using Route127.Bench.Common;

namespace Route127.Bench.Footprint;

/// <summary>Finds how long a client waits while the server gives memory back after a load peak.</summary>
internal static class PauseProbe
{
    public const string BeforeRow = "memory-before";
    public const string AfterRow = "memory-after";

    /// <summary>
    /// The time between two requests. Each makes the server allocate about 1.4 KB. With requests 1 ms apart, that caused a
    /// collection before the one to measure, which then found an empty heap and took a tenth of the time.
    /// </summary>
    public static readonly TimeSpan Interval = TimeSpan.FromMilliseconds(10);

    /// <summary>
    /// Asks for <c>/health</c> on one connection, again and again, and returns the longest wait for an answer. This is not
    /// traffic to the server: only messages postpone the collection. A pause that starts between two requests is up to
    /// <see cref="Interval"/> longer than the wait.
    /// </summary>
    public static async Task<TimeSpan> FindLongestRequestAsync(string host, TimeSpan duration, CancellationToken cancellationToken)
    {
        using var client = new HttpClient { BaseAddress = new Uri($"http://{host}:{HealthProbe.DefaultPort}") };

        // The first requests also open the connection and compile the code of the client.
        for (var i = 0; i < 100; i++)
        {
            await client.GetStringAsync("/health", cancellationToken);
        }

        var longest = TimeSpan.Zero;
        var start = Stopwatch.GetTimestamp();
        do
        {
            var sent = Stopwatch.GetTimestamp();
            await client.GetStringAsync("/health", cancellationToken);
            var elapsed = Stopwatch.GetElapsedTime(sent);
            longest = elapsed > longest ? elapsed : longest;
            await Task.Delay(Interval, cancellationToken);
        }
        while (Stopwatch.GetElapsedTime(start) < duration);

        return longest;
    }
}
