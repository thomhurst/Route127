namespace Route127.Bench.Micro;

/// <summary>Waits for work that other threads do for a benchmark.</summary>
internal static class Waiting
{
    // Only ends a call that would never return.
    private static readonly TimeSpan HangLimit = TimeSpan.FromMinutes(5);

    /// <summary>Returns as soon as a condition is true, and allocates nothing.</summary>
    /// <param name="state">What the condition reads, so that it can be a static function.</param>
    /// <param name="isDone">The condition.</param>
    public static void Until<T>(T state, Func<T, bool> isDone)
    {
        var start = Environment.TickCount64;
        var spinner = new SpinWait();
        while (!isDone(state))
        {
            if (Environment.TickCount64 - start > HangLimit.TotalMilliseconds)
            {
                throw new InvalidOperationException($"The work did not end within {HangLimit}.");
            }

            // Never sleeps, because a sleep would take longer than the work.
            spinner.SpinOnce(sleep1Threshold: -1);
        }
    }
}
