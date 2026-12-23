using Microsoft.Extensions.Time.Testing;
using Route127.Logging;

namespace Route127.Amqp.Server.Tests;

public class LogLimitTests
{
    private readonly FakeTimeProvider _clock = new();

    [Test]
    [Arguments(1)]
    [Arguments(10)]
    public async Task Allows_a_number_of_warnings_in_each_minute_and_counts_the_others(int events)
    {
        var limit = new LogLimit(events);

        for (var i = 0; i < events; i++)
        {
            await Assert.That(limit.TryTake(_clock, out var none)).IsTrue();
            await Assert.That(none).IsEqualTo(0);
        }

        await Assert.That(limit.TryTake(_clock, out _)).IsFalse();
        _clock.Advance(TimeSpan.FromMinutes(1) - TimeSpan.FromTicks(1));
        await Assert.That(limit.TryTake(_clock, out _)).IsFalse();

        _clock.Advance(TimeSpan.FromTicks(1));
        await Assert.That(limit.TryTake(_clock, out var unlogged)).IsTrue();
        await Assert.That(unlogged).IsEqualTo(2);
        _clock.Advance(TimeSpan.FromMinutes(1));
        await Assert.That(limit.TryTake(_clock, out unlogged)).IsTrue();
        await Assert.That(unlogged).IsEqualTo(0);
    }
}
