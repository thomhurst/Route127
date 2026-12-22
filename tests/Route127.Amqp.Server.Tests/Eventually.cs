using System.Diagnostics;
using Microsoft.Extensions.Time.Testing;

namespace Route127.Amqp.Server.Tests;

/// <summary>Waits for conditions that have no event to wait for.</summary>
internal static class Eventually
{
    private static readonly TimeSpan HangLimit = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Advances the clock in steps of one second. For timers that the engine starts at a moment that the test cannot see.
    /// </summary>
    public static Task AdvanceUntilAsync(FakeTimeProvider clock, Func<bool> condition) => IsTrueAsync(() =>
    {
        clock.Advance(TimeSpan.FromSeconds(1));
        return condition();
    });

    public static async Task IsTrueAsync(Func<bool> condition)
    {
        var start = Stopwatch.GetTimestamp();
        while (!condition())
        {
            if (Stopwatch.GetElapsedTime(start) > HangLimit)
            {
                throw new TimeoutException("The condition was not met.");
            }

            await Task.Delay(1);
        }
    }

    /// <summary>Waits until a number has had the same value for a while.</summary>
    public static async Task StopsChangingAsync(Func<int> read)
    {
        var last = -1;
        var since = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(since) < TimeSpan.FromMilliseconds(300))
        {
            var current = read();
            if (current != last)
            {
                last = current;
                since = Stopwatch.GetTimestamp();
            }

            await Task.Delay(1);
        }
    }
}
