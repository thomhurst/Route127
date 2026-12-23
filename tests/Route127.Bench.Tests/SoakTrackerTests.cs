using Microsoft.Extensions.Time.Testing;
using Route127.Bench.Load.Mixed;

namespace Route127.Bench.Tests;

/// <summary>Which arrivals of a message have a reason.</summary>
public class SoakTrackerTests
{
    private const int MaxDeliveries = 2;
    private static readonly DateTimeOffset Start = DateTimeOffset.UnixEpoch;
    private static readonly TimeSpan Lock = TimeSpan.FromSeconds(5);
    private readonly FakeTimeProvider _time = new();
    private readonly SoakTracker _tracker;

    public SoakTrackerTests() => _tracker = new SoakTracker(_time);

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

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task A_client_can_return_a_delivery_after_a_later_one(bool isSettled)
    {
        Arrive(count: 2, at: 6);
        if (isSettled)
        {
            _tracker.Settled(1, 0);
        }

        // The first delivery waited in the buffer of its client until now. Its lock was over after 5 seconds.
        await Assert.That(Arrive()).IsEqualTo(SoakTracker.Late);
        _tracker.Settled(1, 0);

        await AssertFineAsync(redelivered: 0);
        await Assert.That(_tracker.Finished).IsEqualTo(1);
        await Assert.That(_tracker.LateArrivals).IsEqualTo(1);
    }

    [Test]
    public async Task A_late_delivery_must_not_arrive_twice()
    {
        Arrive(count: 2, at: 6);
        _tracker.Settled(1, 0);
        Arrive();

        await Assert.That(Arrive()).IsNull();
        await AssertProblemAsync("arrived after it was settled");
    }

    [Test]
    [Arguments(2)]
    [Arguments(3)]
    public async Task A_settled_message_must_not_arrive_with_a_count_that_was_not_skipped(int count)
    {
        Arrive(count: 2, at: 6);
        _tracker.Settled(1, 0);

        await Assert.That(Arrive(count, at: 12)).IsNull();
        await AssertProblemAsync("arrived after it was settled");
    }

    [Test]
    public async Task Two_receivers_must_not_have_a_lock_at_the_same_time()
    {
        Arrive(count: 2, at: 4);

        await Assert.That(Arrive()).IsNull();
        await AssertProblemAsync("was locked for two receivers at the same time");
    }

    [Test]
    public async Task A_late_delivery_does_not_change_the_newer_one()
    {
        Arrive(count: 2, at: 6);
        Arrive();

        // The second delivery is still locked.
        Arrive(count: 3, at: 10);

        await AssertProblemAsync("arrived again while it was locked");
    }

    [Test]
    public async Task A_client_can_return_a_delivery_after_the_message_was_dead_lettered()
    {
        // The second delivery was the last one, and waited in the buffer of its client.
        _tracker.LeftToExpire(1, 0, Arrive()!.Value);
        Arrive(count: 3, at: 10, reason: SoakTracker.MaxDeliveriesReason);
        _tracker.Settled(1, 0);

        await Assert.That(Arrive(count: 2, at: 5)).IsEqualTo(SoakTracker.Late);
        await AssertFineAsync(redelivered: 1);
    }

    [Test]
    public async Task A_client_can_return_a_delivery_of_the_dead_letter_queue_after_a_later_one()
    {
        _tracker.DeadLettering(1, 0, Arrive()!.Value);
        Arrive(count: 2, at: 6, reason: "soak");
        _tracker.Settled(1, 0);

        await Assert.That(Arrive(count: 1, at: 0.5, reason: "soak")).IsEqualTo(SoakTracker.Late);
        await AssertFineAsync(redelivered: 1);
    }

    [Test]
    public async Task A_settled_message_with_a_skipped_delivery_is_forgotten_after_the_limit()
    {
        Arrive(count: 2, at: 6);
        _tracker.Settled(1, 0);

        _time.Advance(SoakTracker.LateLimit);
        _tracker.ForgetOld();
        await Assert.That(_tracker.Incomplete).IsEqualTo(1);

        _time.Advance(TimeSpan.FromMilliseconds(1));
        _tracker.ForgetOld();
        await Assert.That(_tracker.Incomplete).IsEqualTo(0);

        // The same delivery would have been late before.
        await Assert.That(Arrive()).IsNull();
        await AssertProblemAsync("arrived after it was settled");
    }

    [Test]
    public async Task A_message_that_is_under_way_is_not_forgotten()
    {
        Arrive(count: 2, at: 6);

        _time.Advance(2 * SoakTracker.LateLimit);
        _tracker.ForgetOld();

        await Assert.That(Arrive()).IsEqualTo(SoakTracker.Late);
        _tracker.Settled(1, 0);
        await AssertFineAsync(redelivered: 0);
        await Assert.That(_tracker.Incomplete).IsEqualTo(0);
    }

    [Test]
    public async Task A_delivery_limit_that_the_tracker_cannot_follow_is_refused() =>
        await Assert.That(() => _tracker.Arrived(DeliveryAt(), maxDeliveries: 64)).Throws<ArgumentOutOfRangeException>();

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
