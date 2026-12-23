namespace Route127.Tests.Shared;

/// <summary>The limit of a wait for something that must happen.</summary>
internal static class TestWait
{
    /// <summary>
    /// How long before the test times out a wait ends. The failure then says which wait it was, and the time limit of the test
    /// would only say that the test was too slow.
    /// </summary>
    private static readonly TimeSpan Margin = TimeSpan.FromSeconds(30);

    /// <summary>Some clients refuse a limit of zero, which would hide the wait that used up the time.</summary>
    private static readonly TimeSpan Shortest = TimeSpan.FromSeconds(1);

    /// <summary>
    /// The time that a wait can take when it starts now: almost all that the current test has left. It only ends a test that
    /// hangs. Read it for each wait, and do not keep it in a static field.
    /// </summary>
    /// <remarks>Do not use it for a wait that checks that something does not happen, because a test that passes uses all of it.</remarks>
    public static TimeSpan Limit
    {
        get
        {
            // A thread that does not belong to a test has no context.
            var context = TestContext.Current;
            var now = DateTimeOffset.UtcNow;
            return GetLimit(
                context?.Metadata.TestDetails.Timeout ?? TimeSpan.FromMilliseconds(HangLimitAttribute.Milliseconds),
                now - (context?.Execution.TestStart ?? now));
        }
    }

    /// <param name="timeout">The time limit of the test.</param>
    /// <param name="elapsed">How long the test has run.</param>
    public static TimeSpan GetLimit(TimeSpan timeout, TimeSpan elapsed)
    {
        var limit = timeout - Margin - elapsed;
        return limit > Shortest ? limit : Shortest;
    }
}
