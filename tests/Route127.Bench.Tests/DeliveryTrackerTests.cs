using Route127.Bench.Load;

namespace Route127.Bench.Tests;

public class DeliveryTrackerTests
{
    [Test]
    public async Task Forgets_a_message_that_arrived_and_was_accepted_in_either_order()
    {
        var tracker = new DeliveryTracker(destinations: 1);
        tracker.Sending(1, new SendOperation(0, 1));
        tracker.Sending(2, new SendOperation(0, 1));

        tracker.Accepted(1);
        await Assert.That(tracker.Arrived(1, 0)).IsNotNull();
        await Assert.That(tracker.Arrived(2, 0)).IsNotNull();
        await Assert.That(tracker.UnderWay).IsEqualTo(1);
        tracker.Accepted(2);

        await Assert.That(tracker.UnderWay).IsEqualTo(0);
        await Assert.That(tracker.Duplicates).IsEqualTo(0);
    }

    [Test]
    public async Task Counts_a_second_arrival_as_a_duplicate()
    {
        var tracker = new DeliveryTracker(destinations: 1);
        tracker.Sending(1, new SendOperation(0, 1));
        tracker.Accepted(1);
        tracker.Arrived(1, 0);

        await Assert.That(tracker.Arrived(1, 0)).IsNull();
        await Assert.That(tracker.Duplicates).IsEqualTo(1);
        await Assert.That(tracker.Received).IsEqualTo(1);
    }

    [Test]
    public async Task Needs_every_message_at_every_destination()
    {
        var tracker = new DeliveryTracker(destinations: 2);
        tracker.Sending(1, new SendOperation(0, 1));
        tracker.Accepted(1);

        await Assert.That(tracker.Arrived(1, 0)).IsNull();
        await Assert.That(tracker.Arrived(1, 0)).IsNull();
        await Assert.That(tracker.UnderWay).IsEqualTo(1);
        await Assert.That(tracker.Duplicates).IsEqualTo(1);
        await Assert.That(tracker.Arrived(1, 1)).IsNotNull();
        await Assert.That(tracker.UnderWay).IsEqualTo(0);
    }

    [Test]
    public async Task Counts_a_message_once_when_its_acceptance_and_its_arrival_race()
    {
        const int Messages = 20_000;
        var tracker = new DeliveryTracker(destinations: 1);
        for (var sequence = 0; sequence < Messages; sequence++)
        {
            tracker.Sending(sequence, new SendOperation(0, 1));
        }

        await Assert.That(tracker.UnderWay).IsEqualTo(Messages);
        using var start = new Barrier(2);
        await Task.WhenAll(
            Task.Run(() => ForEachMessage(sequence => tracker.Accepted(sequence))),
            Task.Run(() => ForEachMessage(sequence => tracker.Arrived(sequence, 0))));

        await Assert.That(tracker.UnderWay).IsEqualTo(0);
        await Assert.That(tracker.Received).IsEqualTo(Messages);

        void ForEachMessage(Action<long> action)
        {
            start.SignalAndWait();
            for (var sequence = 0; sequence < Messages; sequence++)
            {
                action(sequence);
            }
        }
    }
}
