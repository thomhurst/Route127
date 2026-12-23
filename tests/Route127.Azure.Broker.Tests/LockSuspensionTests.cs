using Microsoft.Extensions.Time.Testing;

namespace Route127.Azure.Broker.Tests;

public class LockSuspensionTests
{
    private readonly FakeTimeProvider _clock = new();
    private readonly LockTracker _locks;
    private int _rings;

    public LockSuspensionTests() => _locks = new LockTracker(_clock, () => _rings++);

    private long Now => _clock.GetUtcNow().UtcTicks;

    [Test]
    public async Task Suspended_lock_is_not_taken_when_its_time_is_over()
    {
        var token = Add(1, TimeSpan.FromSeconds(10));
        _locks.Suspend(token);
        _clock.Advance(TimeSpan.FromSeconds(20));

        await Assert.That(TryTakeEnded(Now, out _)).IsFalse();
        await Assert.That(_locks.TryGet(token, out _)).IsFalse();
        await Assert.That(_locks.IsSuspended(token)).IsTrue();
        await Assert.That(_locks.Count).IsEqualTo(1);

        await Assert.That(_locks.Resume(token).SequenceNumber).IsEqualTo(1);
        await Assert.That(_locks.IsSuspended(token)).IsFalse();
        await Assert.That(_locks.EntryCount).IsEqualTo(1);
        await Assert.That(TryTakeEnded(Now, out var number)).IsTrue();
        await Assert.That(number).IsEqualTo(1);
        await Assert.That(_locks.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Resumed_lock_has_one_entry_and_the_timer_rings_for_it()
    {
        var token = Add(1, TimeSpan.FromSeconds(10));
        _locks.Suspend(token);
        _locks.Resume(token);
        await Assert.That(_locks.EntryCount).IsEqualTo(1);

        _locks.UpdateTimer();
        _clock.Advance(TimeSpan.FromSeconds(10));

        await Assert.That(_rings).IsEqualTo(1);
    }

    [Test]
    public async Task Renewed_suspended_lock_has_its_new_end()
    {
        var token = Add(1, TimeSpan.FromSeconds(10));
        _locks.Suspend(token);
        var end = Now + TimeSpan.FromSeconds(30).Ticks;
        _locks.Renew(token, end);

        await Assert.That(_locks.Resume(token).EndTicks).IsEqualTo(end);
        _clock.Advance(TimeSpan.FromSeconds(29));
        await Assert.That(TryTakeEnded(Now, out _)).IsFalse();
        _clock.Advance(TimeSpan.FromSeconds(1));
        await Assert.That(TryTakeEnded(Now, out _)).IsTrue();
        await Assert.That(TryTakeEnded(Now, out _)).IsFalse();
    }

    [Test]
    public async Task Suspended_lock_can_be_removed_or_cleared()
    {
        var removed = Add(1, TimeSpan.FromSeconds(10));
        var cleared = Add(2, TimeSpan.FromSeconds(10));
        _locks.Suspend(removed);
        _locks.Suspend(cleared);

        _locks.Remove(removed);
        await Assert.That(_locks.Count).IsEqualTo(1);
        _locks.Clear();
        await Assert.That(_locks.Count).IsEqualTo(0);
        await Assert.That(_locks.IsSuspended(cleared)).IsFalse();
    }

    [Test]
    public async Task Stale_entries_of_suspended_locks_do_not_accumulate()
    {
        var token = Add(1, TimeSpan.FromSeconds(10));
        for (var i = 1; i < 10_000; i++)
        {
            _locks.Suspend(token);
            _locks.Renew(token, Now + i);
            _locks.Resume(token);
        }

        await Assert.That(_locks.EntryCount).IsLessThan(1_000);
        await Assert.That(TryTakeEnded(Now + 9_999, out _)).IsTrue();
    }

    private bool TryTakeEnded(long now, out long number)
    {
        if (!_locks.TryGetEnded(now, out var token, out number))
        {
            return false;
        }

        _locks.Remove(token);

        return true;
    }

    private Guid Add(long number, TimeSpan duration)
    {
        var token = Guid.NewGuid();
        _locks.Add(token, new MessageLock(number, Now + duration.Ticks));

        return token;
    }
}
