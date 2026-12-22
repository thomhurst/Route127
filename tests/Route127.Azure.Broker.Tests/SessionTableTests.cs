namespace Route127.Azure.Broker.Tests;

/// <summary>
/// The rules for scheduled and deferred messages, which clients cannot create yet, and the order of messages in large sessions.
/// </summary>
public class SessionTableTests
{
    // Unconfirmed: whether a session with only deferred messages is listed. SessionManager.List uses these counts.
    [Test]
    public async Task Scheduled_message_makes_its_session_ready_when_it_activates()
    {
        var table = new SessionTable();
        table.Add(1, "a", isScheduled: true);
        var session = table.Find("a")!;
        await Assert.That(session.Ready.First).IsNull();
        await Assert.That((session.MessageCount, session.ScheduledCount)).IsEqualTo((1, 1));

        table.MakeReady(1);

        await Assert.That(session.Ready.First!.Number).IsEqualTo(1);
        await Assert.That((session.MessageCount, session.ScheduledCount)).IsEqualTo((1, 0));
    }

    [Test]
    public async Task Cancelled_scheduled_message_leaves_no_session()
    {
        var table = new SessionTable();
        table.Add(1, "a", isScheduled: true);
        table.Add(2, "a", isScheduled: true);

        table.Remove(1);
        await Assert.That(table.Find("a")!.ScheduledCount).IsEqualTo(1);
        table.Remove(2);

        await Assert.That(table.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Session_that_loses_its_last_ready_message_is_not_available()
    {
        var table = new SessionTable();
        table.Add(1, "a");
        table.Add(2, "a");
        table.MakeAvailable(table.MakeReady(1));

        table.Remove(1);

        await Assert.That(table.FirstAvailable).IsNull();
        await Assert.That(table.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Messages_that_become_ready_in_any_order_are_in_the_order_of_their_numbers()
    {
        const int Messages = 500;
        var random = new Random(127);
        for (var round = 0; round < 20; round++)
        {
            var table = new SessionTable();
            for (var number = 1; number <= Messages; number++)
            {
                table.Add(number, "a");
            }

            var order = Enumerable.Range(1, Messages).ToArray();
            random.Shuffle(order);
            var ready = order[..random.Next(1, Messages)];
            foreach (var number in ready)
            {
                table.MakeReady(number);
            }

            var found = new List<long>();
            for (var message = table.Find("a")!.Ready.First; message is not null; message = message.NextInGroup)
            {
                found.Add(message.Number);
            }

            await Assert.That(found.SequenceEqual(ready.Order().Select(number => (long)number))).IsTrue();
        }
    }
}
