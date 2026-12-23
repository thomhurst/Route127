using Microsoft.Extensions.Time.Testing;
using Route127.Bench.Common;
using Route127.Bench.Load;
using Route127.Tests.Shared;

namespace Route127.Bench.Tests;

/// <summary>
/// Runs a load on a clock that the test moves. The machine can stop the work of the run at any point while the clock goes on,
/// so a test must not let a limit come near before the work that belongs in front of it has finished. It gives the limit
/// <see cref="FarLimit"/>, moves the clock by <see cref="SmallStep"/> until that work has finished, and by more after it.
/// </summary>
internal static class FakeClockRun
{
    /// <summary>
    /// With <see cref="SmallStep"/> alone, the clock would need hours to get here, because each step takes at least a real
    /// millisecond. A test that hangs ends long before that.
    /// </summary>
    public static readonly TimeSpan FarLimit = TimeSpan.FromDays(1);

    /// <summary>Shorter than the interval in which a run looks whether it can go on.</summary>
    public static readonly TimeSpan SmallStep = TimeSpan.FromMilliseconds(5);

    /// <summary>
    /// Reaches <see cref="FarLimit"/> in a few hundred steps. <see cref="ProgressLimit"/> counts a step in full only when it is
    /// shorter than a twentieth of the limit.
    /// </summary>
    public static readonly TimeSpan LargeStep = TimeSpan.FromMinutes(5);

    /// <param name="nextStep">Called before each step. Says how far the clock moves.</param>
    /// <param name="readServer">The run calls it at the start and at the end of the measurement, and for each sample.</param>
    public static async Task<LoadOutcome> RunAsync(
        ILoadTarget target, LoadOptions options, FakeTimeProvider time, Func<LoadRun, TimeSpan> nextStep, Func<ProcessReading?>? readServer = null)
    {
        using var hang = new CancellationTokenSource(TestWait.Limit);
        var load = new LoadRun(target, options, time, (timestamp, token) => WaitAsync(time, timestamp, token), readServer ?? (() => null));
        var run = load.RunAsync(CancellationToken.None);
        while (!run.IsCompleted)
        {
            time.Advance(nextStep(load));

            // Gives the run time to work between two steps of the clock.
            await Task.Delay(1, hang.Token);
        }

        return await run;
    }

    /// <summary>Waits until a timestamp of the clock, for the open loop.</summary>
    public static async ValueTask WaitAsync(FakeTimeProvider time, long timestamp, CancellationToken cancellationToken)
    {
        if (time.GetElapsedTime(time.GetTimestamp(), timestamp) is { Ticks: > 0 } remaining)
        {
            await Task.Delay(remaining, time, cancellationToken);
        }
    }
}
