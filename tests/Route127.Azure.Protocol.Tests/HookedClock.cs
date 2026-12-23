using Microsoft.Extensions.Time.Testing;

namespace Route127.Azure.Protocol.Tests;

/// <summary>A clock that a test controls, and whose next read the test can make fail.</summary>
internal sealed class HookedClock(DateTimeOffset start) : FakeTimeProvider(start)
{
    private Action? _onNextRead;

    /// <summary>Called once, when the clock is read next.</summary>
    public Action? OnNextRead
    {
        get => _onNextRead;
        set => _onNextRead = value;
    }

    public override DateTimeOffset GetUtcNow()
    {
        Interlocked.Exchange(ref _onNextRead, null)?.Invoke();

        return base.GetUtcNow();
    }
}
