using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

public class StoreExpiryTests
{
    [Test]
    [Arguments(1)]
    [Arguments(127)]
    public async Task Expiry_times_stay_with_their_messages_after_random_operations(int seed)
    {
        var random = new Random(seed);
        var store = new MessageStore(TestSize.Create());
        var message = TestMessages.CreateText();
        var expected = new List<(long Number, long ExpiryTicks)>();
        for (var step = 1; step <= 20_000; step++)
        {
            // Few messages remain at a time, so that blocks become empty and are used again.
            var expiryTicks = random.Next(3) == 0 ? ExpiryTime.Never : random.Next(1, int.MaxValue);
            if (expected.Count == 0 || (expected.Count < 100 && random.Next(2) == 0))
            {
                var number = store.Add(new StoredMessage(message), StoredState.Ready, expiryTicks);
                expected.Add((number, expiryTicks));
            }
            else
            {
                var position = random.Next(expected.Count);
                var number = expected[position].Number;
                expected.RemoveAt(position);
                if (random.Next(4) == 0)
                {
                    expected.Add((store.MoveToEnd(number, 0, expiryTicks, StoredState.Ready), expiryTicks));
                }
                else
                {
                    store.Remove(number);
                }
            }

            if (step % 100 == 0)
            {
                await Assert.That(expected.All(item => store.GetExpiryTicks(item.Number) == item.ExpiryTicks)).IsTrue();
            }
        }
    }

    [Test]
    public async Task Expiring_messages_that_come_and_go_reuse_the_memory_of_their_expiry_times()
    {
        var store = new MessageStore(TestSize.Create());
        var message = TestMessages.CreateText();
        SendAndRemove(2 * MessageSegment.SlotCount);

        var before = GC.GetAllocatedBytesForCurrentThread();
        SendAndRemove(MessageSegment.SlotCount / 2);
        var withinSegment = GC.GetAllocatedBytesForCurrentThread() - before;

        await Assert.That(withinSegment).IsEqualTo(0);

        void SendAndRemove(int count)
        {
            for (var i = 0; i < count; i++)
            {
                store.Remove(store.Add(new StoredMessage(message), StoredState.Ready, expiryTicks: 1));
            }
        }
    }
}
