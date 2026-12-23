using Route127.Testing;

namespace Route127.Amqp.Server.Tests;

/// <summary>The queues of all links of a connection share one array.</summary>
public class QueuedItemsTests
{
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(3)]
    public async Task Queues_keep_their_own_order_in_the_shared_array(int seed)
    {
        const int Links = 7;
        var random = new Random(seed);
        var items = new QueuedItems();
        var queues = CreateQueues(Links);
        var expected = queues.Select(_ => new Queue<uint>()).ToArray();
        var mistakes = 0;
        for (var i = 0u; i < 100_000; i++)
        {
            // Phases in which the queues grow and in which they become empty.
            var adds = random.Next(100) < (i / 5_000 % 2 == 0 ? 70 : 30);
            var link = random.Next(Links);
            if (adds)
            {
                items.Enqueue(queues[link], new TransferQueue.Item { MessageFormat = i });
                expected[link].Enqueue(i);
            }
            else if (items.TryPeek(queues[link], out var item))
            {
                items.Dequeue(queues[link]);
                mistakes += expected[link].TryDequeue(out var id) && id == item.MessageFormat ? 0 : 1;
            }
            else
            {
                mistakes += expected[link].Count;
            }

            mistakes += queues[link].ItemCount == expected[link].Count ? 0 : 1;
        }

        await Assert.That(mistakes).IsEqualTo(0);
        await Assert.That(items.Count).IsEqualTo(expected.Sum(queue => queue.Count));
    }

    [Test]
    public async Task Places_are_used_again_before_the_array_grows()
    {
        var items = new QueuedItems();
        var queues = CreateQueues(2);

        // One item always stays, so the array never starts again from the beginning.
        items.Enqueue(queues[0], default);
        for (var i = 0; i < 10_000; i++)
        {
            items.Enqueue(queues[1], default);
            items.Enqueue(queues[1], default);
            items.Dequeue(queues[1]);
            items.Dequeue(queues[1]);
        }

        await Assert.That(items.Capacity).IsEqualTo(4);
    }

    private static Queue[] CreateQueues(int count)
    {
        var session = new SessionWindow(0, 0, 0, new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget())));
        return [.. Enumerable.Range(0, count).Select(_ => new Queue(session))];
    }

    private sealed class Queue(SessionWindow session) : TransferQueue(session, handle: 0)
    {
        protected internal override void OnWritable()
        {
        }
    }
}
