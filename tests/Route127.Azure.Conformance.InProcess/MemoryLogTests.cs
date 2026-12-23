using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.HarnessTests;

public sealed class MemoryLogTests
{
    [Test]
    public async Task It_drops_the_oldest_lines_and_says_when_a_window_misses_some()
    {
        var clock = new FakeTimeProvider();
        using var log = new MemoryLog(capacity: 2, clock);
        var logger = log.CreateLogger("Test");
        var start = clock.GetUtcNow();
        logger.LogDebug("one");
        clock.Advance(TimeSpan.FromSeconds(1));
        var second = clock.GetUtcNow();
        logger.LogDebug("two");

        var full = log.ReadSince(start, out var isFullComplete);
        logger.LogDebug("three");
        var trimmed = log.ReadSince(start, out var isTrimmedComplete);
        var recent = log.ReadSince(second, out var isRecentComplete);

        await Assert.That(full.Split('\n').Select(line => line.Split(": ")[1])).IsEquivalentTo(["one", "two"]);
        await Assert.That(isFullComplete).IsTrue();
        await Assert.That(trimmed.Split('\n').Select(line => line.Split(": ")[1])).IsEquivalentTo(["two", "three"]);
        await Assert.That(isTrimmedComplete).IsFalse();
        await Assert.That(recent).IsEqualTo(trimmed);
        await Assert.That(isRecentComplete).IsTrue();
    }
}
