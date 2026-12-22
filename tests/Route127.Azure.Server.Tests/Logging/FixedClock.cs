namespace Route127.Azure.Server.Tests.Logging;

/// <summary>A clock that moves only when a test sets it, in a time zone other than UTC.</summary>
internal sealed class FixedClock : TimeProvider
{
    public const string Text = "2026-01-02T03:04:05.006Z";

    private long _ticks = new DateTimeOffset(2026, 1, 2, 5, 4, 5, 6, TimeSpan.FromHours(2)).Ticks;

    public override DateTimeOffset GetUtcNow() => new(Volatile.Read(ref _ticks), TimeSpan.FromHours(2));

    public void Advance(TimeSpan time) => Interlocked.Add(ref _ticks, time.Ticks);
}
