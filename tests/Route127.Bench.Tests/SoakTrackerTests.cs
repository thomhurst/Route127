using Route127.Bench.Load.Mixed;

namespace Route127.Bench.Tests;

/// <summary>Which arrivals of a message have a reason.</summary>
public class SoakTrackerTests
{
    private const int MaxDeliveries = 2;
    private static readonly DateTimeOffset Start = DateTimeOffset.UnixEpoch;
    private static readonly TimeSpan Lock = TimeSpan.FromSeconds(5);
    private readonly SoakTracker _tracker = new();

    [Before(Test)]
    public void Send()
    {
        _tracker.Sending(1, destinations: 1);
        _tracker.Accepted(1);
    }

    [Test]
    public async Task A_message_that_is_settled_once_is_finished()
    {
        await Assert.That(Arrive()).IsEqualTo(1);
        await Assert.That(_tracker.UnderWay).IsEqualTo(1);

        _tracker.Settled(1, 0);

        await AssertFineAsync(redelivered: 0);
    }

    [Test]
    public async Task A_message_is_under_way_until_it_is_settled_at_every_destination()
    {
        _tracker.Sending(2, destinations: 2);
        _tracker.Arrived(new SoakDelivery(2, 0, 1, Start, Start + Lock), MaxDeliveries);
        _tracker.Settled(2, 0);
        _tracker.Arrived(new SoakDelivery(2, 1, 1, Start, Start + Lock), MaxDeliveries);
        _tracker.Settled(2, 1);

        // Its send has not returned.
        await Assert.That(_tracker.Finished).IsEqualTo(0);
        _tracker.Accepted(2);
        await Assert.That(_tracker.Finished).IsEqualTo(1);

        // The other message has not arrived.
        await Assert.That(_tracker.UnderWay).IsEqualTo(1);
    }

    [Test]
    public async Task A_message_must_not_arrive_after_it_was_settled()
    {
        Arrive();
        _tracker.Settled(1, 0);

        await Assert.That(Arrive(count: 2, at: 60)).IsNull();
        await AssertProblemAsync("arrived after it was settled");
    }

    [Test]
    public async Task A_message_must_not_arrive_at_a_destination_that_has_settled_it()
    {
        _tracker.Sending(2, destinations: 2);
        _tracker.Arrived(new SoakDelivery(2, 0, 1, Start, Start + Lock), MaxDeliveries);
        _tracker.Settled(2, 0);

        await Assert.That(_tracker.Arrived(new SoakDelivery(2, 0, 2, Start + Lock, Start + (2 * Lock)), MaxDeliveries)).IsNull();
        await AssertProblemAsync("arrived after it was settled");
    }

    [Test]
    public async Task A_message_comes_back_when_its_lock_has_expired()
    {
        _tracker.LeftToExpire(1, 0, Arrive()!.Value);

        await Assert.That(Arrive(count: 2, at: 5)).IsEqualTo(2);
        _tracker.Settled(1, 0);

        await AssertFineAsync(redelivered: 1);
        await Assert.That(_tracker.Expired).IsEqualTo(1);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task A_message_must_not_come_back_before_its_lock_expires(bool isLeft)
    {
        var number = Arrive()!.Value;
        if (isLeft)
        {
            _tracker.LeftToExpire(1, 0, number);
        }

        Arrive(count: 2, at: 4.9);

        await AssertProblemAsync("arrived again while it was locked");
    }

    [Test]
    public async Task A_message_must_not_be_completed_after_its_lock_has_expired()
    {
        _tracker.LeftToExpire(1, 0, Arrive()!.Value);
        _tracker.CompletedTooLate(DeliveryAt());

        await AssertProblemAsync("was completed after its lock had expired");
    }

    [Test]
    public async Task An_abandoned_message_comes_back_at_once()
    {
        _tracker.Abandoning(1, 0, Arrive()!.Value);
        Arrive(count: 2, at: 0.1);
        _tracker.Settled(1, 0);

        await AssertFineAsync(redelivered: 1);
    }

    [Test]
    public async Task A_lost_lock_is_a_reason_when_its_time_is_over()
    {
        var number = Arrive()!.Value;
        _tracker.LockLost(DeliveryAt(), number, Start + Lock);
        Arrive(count: 2, at: 5);
        _tracker.Settled(1, 0);

        await AssertFineAsync(redelivered: 1);
    }

    [Test]
    public async Task A_lock_must_not_be_lost_before_its_time_is_over()
    {
        _tracker.LockLost(DeliveryAt(), Arrive()!.Value, Start + TimeSpan.FromSeconds(3));

        await AssertProblemAsync("lost its lock too early");
    }

    [Test]
    public async Task A_late_answer_does_not_change_a_newer_delivery()
    {
        var first = Arrive()!.Value;
        Arrive(count: 2, at: 5);
        _tracker.LockLost(DeliveryAt(), first, Start + (2 * Lock));

        // The second delivery is still locked.
        Arrive(count: 3, at: 6);

        await AssertProblemAsync("arrived again while it was locked");
    }

    [Test]
    public async Task A_dead_lettered_message_arrives_at_the_dead_letter_queue()
    {
        _tracker.DeadLettering(1, 0, Arrive()!.Value);
        Arrive(at: 0.1, reason: "soak");
        _tracker.Settled(1, 0);

        await AssertFineAsync(redelivered: 1);
        await Assert.That(_tracker.DeadLettered).IsEqualTo(1);
    }

    [Test]
    public async Task A_message_whose_locks_all_expire_is_dead_lettered()
    {
        _tracker.LeftToExpire(1, 0, Arrive()!.Value);
        _tracker.LeftToExpire(1, 0, Arrive(count: 2, at: 5)!.Value);
        Arrive(count: 2, at: 10, reason: SoakTracker.MaxDeliveriesReason);
        _tracker.Settled(1, 0);

        await AssertFineAsync(redelivered: 2);
    }

    [Test]
    [Arguments(1, SoakTracker.MaxDeliveriesReason)]
    [Arguments(2, "other")]
    public async Task A_message_must_not_be_dead_lettered_without_a_cause(int count, string reason)
    {
        _tracker.LeftToExpire(1, 0, Arrive()!.Value);
        Arrive(count, at: 5, reason);

        await AssertProblemAsync("dead-lettered without a cause");
    }

    [Test]
    public async Task A_dead_lettered_message_must_not_arrive_at_its_queue()
    {
        _tracker.DeadLettering(1, 0, Arrive()!.Value);
        Arrive(count: 2, at: 5);

        await AssertProblemAsync("arrived at its entity after it was dead-lettered");
    }

    [Test]
    public async Task Deliveries_that_no_receiver_got_are_counted()
    {
        Arrive(count: 3, at: 10);
        _tracker.Settled(1, 0);

        await AssertFineAsync(redelivered: 0);
        await Assert.That(_tracker.Unseen).IsEqualTo(2);
    }

    private static SoakDelivery DeliveryAt(int count = 1, double at = 0, string? reason = null)
    {
        var lockedAt = Start + TimeSpan.FromSeconds(at);
        return new SoakDelivery(1, 0, count, lockedAt, lockedAt + Lock, reason);
    }

    private int? Arrive(int count = 1, double at = 0, string? reason = null) => _tracker.Arrived(DeliveryAt(count, at, reason), MaxDeliveries);

    private async Task AssertFineAsync(long redelivered)
    {
        await Assert.That(_tracker.Examples).IsEmpty();
        await Assert.That(_tracker.UnderWay).IsEqualTo(0);
        await Assert.That(_tracker.Redelivered).IsEqualTo(redelivered);
    }

    private async Task AssertProblemAsync(string text)
    {
        await Assert.That(_tracker.Problems).IsEqualTo(1);
        await Assert.That(_tracker.Examples.Single()).Contains(text);
    }
}
