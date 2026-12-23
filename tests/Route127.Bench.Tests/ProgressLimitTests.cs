using Microsoft.Extensions.Time.Testing;
using Route127.Bench.Load;

namespace Route127.Bench.Tests;

public class ProgressLimitTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    [Test]
    public async Task Passes_after_the_limit_without_progress()
    {
        var time = new FakeTimeProvider();
        var limit = new ProgressLimit(time, Limit);

        await Assert.That(LooksUntilPassed(time, limit, TimeSpan.FromMilliseconds(10))).IsEqualTo(3_000);
    }

    [Test]
    public async Task Progress_starts_the_limit_again()
    {
        var time = new FakeTimeProvider();
        var limit = new ProgressLimit(time, Limit);
        for (var look = 0; look < 29; look++)
        {
            time.Advance(TimeSpan.FromSeconds(1));
            await Assert.That(limit.HasPassed()).IsFalse();
        }

        time.Advance(TimeSpan.FromSeconds(1));
        limit.Restart();

        await Assert.That(LooksUntilPassed(time, limit, TimeSpan.FromSeconds(1))).IsEqualTo(30);
    }

    [Test]
    public async Task A_long_pause_counts_only_as_a_part_of_the_limit()
    {
        var time = new FakeTimeProvider();
        var limit = new ProgressLimit(time, Limit);

        time.Advance(TimeSpan.FromHours(1));

        await Assert.That(limit.HasPassed()).IsFalse();
        await Assert.That(LooksUntilPassed(time, limit, TimeSpan.FromSeconds(1))).IsEqualTo(29);
    }

    /// <summary>A tool that is always slow still ends, so a loss is always reported.</summary>
    [Test]
    public async Task Pauses_between_all_looks_do_not_prevent_the_end()
    {
        var time = new FakeTimeProvider();

        await Assert.That(LooksUntilPassed(time, new ProgressLimit(time, Limit), TimeSpan.FromHours(1))).IsEqualTo(20);
    }

    private static int LooksUntilPassed(FakeTimeProvider time, ProgressLimit limit, TimeSpan step)
    {
        for (var looks = 1; ; looks++)
        {
            time.Advance(step);
            if (limit.HasPassed())
            {
                return looks;
            }
        }
    }
}
