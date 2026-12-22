using System.Diagnostics;
using System.Globalization;
using Route127.Bench.Common;

namespace Route127.Bench.Footprint;

/// <summary>Runs inside the probe container and times processes that Docker starts in its process namespace.</summary>
internal static class StartProbe
{
    /// <summary>The line that tells the tool to start the next server. Every other line is a time in milliseconds.</summary>
    public const string Waiting = "waiting";

    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    public static void Run(string command, int runs, TextWriter output, CancellationToken cancellationToken)
    {
        // Compiles the code of the health check before the first measurement.
        try
        {
            HealthProbe.WaitUntilReady("127.0.0.1", HealthProbe.DefaultPort, TimeSpan.Zero, cancellationToken);
        }
        catch (TimeoutException)
        {
        }

        for (var run = 0; run < runs; run++)
        {
            output.WriteLine(Waiting);
            output.Flush();

            var (processId, start) = WaitForProcess(command, cancellationToken);
            var ready = HealthProbe.WaitUntilReady("127.0.0.1", HealthProbe.DefaultPort, Limit, cancellationToken);
            output.WriteLine(Stopwatch.GetElapsedTime(start, ready).TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture));
            output.Flush();

            while (Directory.Exists($"/proc/{processId}"))
            {
                cancellationToken.ThrowIfCancellationRequested();
                Thread.Sleep(1);
            }
        }
    }

    /// <summary>
    /// Waits for a process whose command line starts with <paramref name="command"/>. The container runtime creates the
    /// process first and then replaces its program, so its command line is the runtime's own until the server starts.
    /// </summary>
    private static (string ProcessId, long Timestamp) WaitForProcess(string command, CancellationToken cancellationToken)
    {
        var self = Environment.ProcessId.ToString(CultureInfo.InvariantCulture);
        var limit = Stopwatch.StartNew();
        while (limit.Elapsed < Limit)
        {
            cancellationToken.ThrowIfCancellationRequested();
            foreach (var directory in Directory.EnumerateDirectories("/proc"))
            {
                var processId = Path.GetFileName(directory);
                if (char.IsAsciiDigit(processId[0]) && processId != self && ReadProgram(directory) == command)
                {
                    return (processId, Stopwatch.GetTimestamp());
                }
            }
        }

        throw new TimeoutException($"No process started with the command {command}.");
    }

    private static string? ReadProgram(string directory)
    {
        try
        {
            return File.ReadAllText($"{directory}/cmdline").Split('\0')[0];
        }
        catch (IOException)
        {
            // The process ended between the listing and the read.
            return null;
        }
    }
}
