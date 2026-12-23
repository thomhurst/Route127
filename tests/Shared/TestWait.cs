namespace Route127.Tests.Shared;

/// <summary>The limit of a wait for something that must happen.</summary>
/// <remarks>The conformance projects compile this file without the others here, so it must not use them.</remarks>
internal static class TestWait
{
    /// <summary>
    /// The milliseconds that a test has by default. The slowest tests take less than a minute, but several times longer when
    /// other work keeps every core busy. A CI job of 15 minutes, which needs about one for everything else, has time for two
    /// hangs in a row.
    /// </summary>
    public const int DefaultTimeout = 5 * 60_000;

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
    public static TimeSpan Limit => GetLimitBefore(TimeSpan.Zero);

    /// <summary>A shorter <see cref="Limit"/>, for a wait inside another one that must not end first.</summary>
    /// <param name="earlier">How long before the other wait this one ends.</param>
    /// <remarks>The order is not certain when the test has almost no time left, because no limit is shorter than a second.</remarks>
    public static TimeSpan GetLimitBefore(TimeSpan earlier)
    {
        // A thread that does not belong to a test has no context.
        var context = TestContext.Current;
        var now = DateTimeOffset.UtcNow;
        return GetLimit(
            context?.Metadata.TestDetails.Timeout ?? TimeSpan.FromMilliseconds(DefaultTimeout),
            now - (context?.Execution.TestStart ?? now) + earlier);
    }

    /// <param name="timeout">The time limit of the test.</param>
    /// <param name="elapsed">How long the test has run.</param>
    public static TimeSpan GetLimit(TimeSpan timeout, TimeSpan elapsed)
    {
        var limit = timeout - Margin - elapsed;
        return limit > Shortest ? limit : Shortest;
    }
}
