using Microsoft.Extensions.Time.Testing;

namespace Route127.Azure.Broker.Tests;

public class LockTimerTests
{
    [Test]
    public async Task Request_that_arrives_while_the_timer_is_set_is_not_lost()
    {
        var clock = new HookedClock();
        var timer = new LockTimer(clock, () => { });
        var now = clock.GetUtcNow().UtcTicks;

        // Another thread can request a time at this point, and only later call Apply.
        clock.OnChange = () => timer.Request(now + TimeSpan.TicksPerSecond);
        timer.Request(now + TimeSpan.TicksPerMinute);
        timer.Apply();
        clock.OnChange = () => { };
        timer.Apply();

        await Assert.That(clock.Waits[^1]).IsEqualTo(TimeSpan.FromSeconds(1));
    }

    [Test]
    public async Task Apply_inside_a_call_to_the_timer_does_not_recurse_and_the_last_request_wins()
    {
        var clock = new HookedClock();
        var timer = new LockTimer(clock, () => { });
        var now = clock.GetUtcNow().UtcTicks;
        clock.OnChange = () =>
        {
            clock.OnChange = () => { };
            timer.Request(LockTimer.Never);
            timer.Apply();
        };

        timer.Request(now + TimeSpan.TicksPerMinute);
        timer.Apply();

        await Assert.That(clock.Waits).IsEquivalentTo([TimeSpan.FromMinutes(1), Timeout.InfiniteTimeSpan]);
    }

    [Test]
    public async Task Wait_is_rounded_up_to_milliseconds_and_limited()
    {
        var clock = new HookedClock();
        var timer = new LockTimer(clock, () => { });
        var now = clock.GetUtcNow().UtcTicks;
        foreach (var ticks in new[] { now + 1, now - 1, now + TimeSpan.FromDays(400).Ticks })
        {
            timer.Request(ticks);
            timer.Apply();
        }

        await Assert.That(clock.Waits).IsEquivalentTo([TimeSpan.FromMilliseconds(1), TimeSpan.Zero, TimeSpan.FromDays(1)]);
    }

    [Test]
    [Arguments(60, 0)]
    [Arguments(90, 0)]
    [Arguments(20, 40)]
    public async Task Clock_that_advances_while_the_timer_is_set_does_not_delay_it(int during, int after)
    {
        var clock = new AdvancingClock();
        var rings = 0;
        var timer = new LockTimer(clock, () => rings++);
        timer.Request(clock.GetUtcNow().UtcTicks + TimeSpan.TicksPerMinute);

        // A client can have the message already, and its test advances the clock before the server has set the timer.
        clock.AdvanceAfterNextRead = TimeSpan.FromSeconds(during);
        timer.Apply();
        clock.Advance(TimeSpan.FromSeconds(after));

        await Assert.That(rings).IsEqualTo(1);
    }

    /// <summary>A clock that another thread advances just after it was read.</summary>
    private sealed class AdvancingClock : FakeTimeProvider
    {
        public TimeSpan AdvanceAfterNextRead { get; set; }

        public override DateTimeOffset GetUtcNow()
        {
            var now = base.GetUtcNow();
            var step = AdvanceAfterNextRead;
            AdvanceAfterNextRead = TimeSpan.Zero;
            if (step > TimeSpan.Zero)
            {
                Advance(step);
            }

            return now;
        }
    }

    /// <summary>A clock whose only timer never rings and calls the test each time it is set.</summary>
    private sealed class HookedClock : FakeTimeProvider
    {
        public Action OnChange { get; set; } = () => { };

        public List<TimeSpan> Waits { get; } = [];

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) => new HookedTimer(this);

        private sealed class HookedTimer(HookedClock clock) : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                clock.Waits.Add(dueTime);
                clock.OnChange();
                return true;
            }

            public void Dispose()
            {
            }

            public ValueTask DisposeAsync() => default;
        }
    }
}
