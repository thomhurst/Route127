namespace Route127.Azure.Conformance.Harness;

/// <summary>
/// How far the clock of the server is from the clock of the tests. The virtual machine of Docker can drift on a laptop. The
/// client compares its own clock with the lock times of the server, so tests of lock renewal then fail in a confusing way.
/// </summary>
internal sealed record ServerClock(TimeSpan Offset)
{
    // The date in a response has whole seconds.
    private static readonly TimeSpan Precision = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan Tolerance = TimeSpan.FromSeconds(2);

    public static ServerClock Same { get; } = new(TimeSpan.Zero);

    /// <summary>What to add to the output of a failed test, or null when the clocks agree.</summary>
    public string? Warning => Offset.Duration() <= Tolerance
        ? null
        : FormattableString.Invariant(
            $"The clock of the server is about {Offset.Duration().TotalSeconds:0} seconds {(Offset > TimeSpan.Zero ? "ahead of" : "behind")} the clock of the tests, so tests that depend on lock times can fail. Restart Docker to correct it.");

    public static async Task<ServerClock> CompareAsync(Uri server, CancellationToken cancellationToken)
    {
        using var http = new HttpClient { BaseAddress = server };
        var before = DateTimeOffset.UtcNow;
        using var response = await http.GetAsync("/health", cancellationToken);
        var after = DateTimeOffset.UtcNow;
        return response.Headers.Date is { } date ? new(Compare(before, date, after)) : Same;
    }

    public DateTimeOffset ToServerTime(DateTimeOffset time) => time + Offset;

    /// <summary>Returns the smallest offset that explains the date, which is zero when the clocks can agree.</summary>
    internal static TimeSpan Compare(DateTimeOffset before, DateTimeOffset date, DateTimeOffset after)
    {
        var earliest = date - after;
        var latest = date + Precision - before;
        return earliest > TimeSpan.Zero ? earliest : latest < TimeSpan.Zero ? latest : TimeSpan.Zero;
    }
}
