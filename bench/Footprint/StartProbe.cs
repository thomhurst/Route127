using System.Diagnostics;
using System.Globalization;
using Route127.Bench.Common;

namespace Route127.Bench.Footprint;

/// <summary>Runs inside the probe container and times processes that Docker starts in its process namespace.</summary>
internal static class StartProbe
{
    /// <summary>The line that tells the tool to start the next server.</summary>
    public const string Waiting = "waiting";

    /// <summary>
    /// The line for a start that was not seen in time. The tool removes that server, as it does after a line with a
    /// time in milliseconds.
    /// </summary>
    public const string Discarded = "discarded";

    /// <summary>
    /// How far the measured start may be from the real one. A longer gap between two looks at the processes means that
    /// the probe did not get the CPU, and the server may have done much of its work in that gap.
    /// </summary>
    public static readonly TimeSpan MaximumUncertainty = TimeSpan.FromMilliseconds(1);

    /// <summary>
    /// How long Docker may take to start the server. That time is not part of the measurement, and a busy machine can
    /// hold up a single <c>docker run</c> for more than 30 seconds.
    /// </summary>
    internal static readonly TimeSpan StartLimit = TimeSpan.FromMinutes(2);

    private static readonly TimeSpan ReadyLimit = TimeSpan.FromSeconds(30);

    /// <summary>How many servers the probe asks for, at most, to get the given number of usable times.</summary>
    public static int MaximumAttempts(int runs) => (runs * 2) + 10;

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

        var measured = 0;
        for (var attempt = 0; measured < runs && attempt < MaximumAttempts(runs); attempt++)
        {
            // Read before the tool can start the server, so the server cannot be older than this.
            var before = Stopwatch.GetTimestamp();
            output.WriteLine(Waiting);
            output.Flush();

            var (processId, start, uncertainty) = WaitForStart(() => FindProcess(command), before, TimeProvider.System, cancellationToken);
            var ready = HealthProbe.WaitUntilReady("127.0.0.1", HealthProbe.DefaultPort, ReadyLimit, cancellationToken);
            if (uncertainty > MaximumUncertainty)
            {
                output.WriteLine(Discarded);
            }
            else
            {
                measured++;
                output.WriteLine(Stopwatch.GetElapsedTime(start, ready).TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture));
            }

            output.Flush();

            while (Directory.Exists($"/proc/{processId}"))
            {
                cancellationToken.ThrowIfCancellationRequested();
                Thread.Sleep(1);
            }
        }
    }

    /// <summary>
    /// Looks until <paramref name="find"/> returns a process. The kernel does not record when a process started its
    /// program, only when the container runtime created it, in steps of 10 ms. The program started after the last look
    /// that did not see it, so that moment is the start. The time from there until the look that found it is how far off
    /// the start can be.
    /// </summary>
    /// <param name="before">A timestamp from before the process could start.</param>
    internal static (string ProcessId, long Start, TimeSpan Uncertainty) WaitForStart(
        Func<string?> find,
        long before,
        TimeProvider time,
        CancellationToken cancellationToken)
    {
        var lastMiss = before;
        while (time.GetElapsedTime(before) < StartLimit)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var look = time.GetTimestamp();
            if (find() is { } processId)
            {
                return (processId, lastMiss, time.GetElapsedTime(lastMiss));
            }

            lastMiss = look;
        }

        throw new TimeoutException($"The server process did not start within {StartLimit.TotalSeconds:0} seconds.");
    }

    /// <summary>
    /// Finds a process whose command line starts with <paramref name="command"/>. The container runtime creates the
    /// process first and then replaces its program, so its command line is the runtime's own until the server starts.
    /// </summary>
    private static string? FindProcess(string command)
    {
        var self = Environment.ProcessId.ToString(CultureInfo.InvariantCulture);
        foreach (var directory in Directory.EnumerateDirectories("/proc"))
        {
            var processId = Path.GetFileName(directory);
            if (char.IsAsciiDigit(processId[0]) && processId != self && ReadProgram(directory) == command)
            {
                return processId;
            }
        }

        return null;
    }

    private static string? ReadProgram(string directory)
    {
        try
        {
            return File.ReadAllText($"{directory}/cmdline").Split('\0')[0];
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            // The process ended between the listing and the read, or it belongs to another user.
            return null;
        }
    }
}
