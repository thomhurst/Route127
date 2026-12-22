namespace Route127.Azure.Server.Tests.Logging;

/// <summary>A clock that stands still, in a time zone other than UTC.</summary>
internal sealed class FixedClock : TimeProvider
{
    public const string Text = "2026-01-02T03:04:05.006Z";

    public override DateTimeOffset GetUtcNow() => new(2026, 1, 2, 5, 4, 5, 6, TimeSpan.FromHours(2));
}
