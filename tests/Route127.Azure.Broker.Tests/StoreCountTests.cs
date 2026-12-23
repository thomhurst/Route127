using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

public class StoreCountTests
{
    [Test]
    [Arguments(1)]
    [Arguments(127)]
    public async Task Counts_equal_a_full_scan_after_random_operations(int seed)
    {
        var random = new Random(seed);
        var store = new MessageStore(TestSize.Create());
        var numbers = new List<long>();
        for (var step = 1; step <= 20_000; step++)
        {
            var state = (StoredState)random.Next(4);
            var operation = random.Next(10);
            if (operation < 4 || numbers.Count == 0)
            {
                numbers.Add(store.Add(TestMessages.CreateText(new string('x', random.Next(20))), 0, state));
            }
            else
            {
                var position = random.Next(numbers.Count);
                if (operation < 7)
                {
                    store.SetState(numbers[position], state);
                }
                else
                {
                    store.Remove(numbers[position]);
                    numbers.RemoveAt(position);
                }
            }

            if (step % 500 == 0)
            {
                await Assert.That((store.Count, store.ReadyCount, store.ScheduledCount, store.SizeInBytes)).IsEqualTo(Scan(store));
                await Assert.That(store.Count).IsEqualTo(numbers.Count);
            }
        }
    }

    [Test]
    public async Task Entity_counts_equal_a_full_scan_after_random_operations()
    {
        var random = new Random(127);
        var fixture = new BrokerFixture();
        fixture.CreateQueue();
        var entity = (MessageEntity)fixture.GetEntity();
        var locking = new RecordingDeliverySink();
        var removing = new RecordingDeliverySink();
        var lockingConsumer = BrokerFixture.Require(entity.AddConsumer(locking, new ConsumerOptions(ReceiveMode.PeekLock)));
        var removingConsumer = BrokerFixture.Require(entity.AddConsumer(removing, new ConsumerOptions(ReceiveMode.ReceiveAndDelete)));
        for (var step = 0; step < 5000; step++)
        {
            switch (random.Next(6))
            {
                case 0:
                    lockingConsumer.UpdateCredit((uint)random.Next(3), drain: true);
                    break;
                case 1:
                    removingConsumer.UpdateCredit((uint)random.Next(4), drain: true);
                    break;
                case 2:
                    Settle(random);
                    break;
                default:
                    BrokerFixture.Send(entity, new string('x', random.Next(20)));
                    break;
            }
        }

        var stored = new List<OutgoingDelivery>();
        var page = new OutgoingDelivery[PeekScan.MaxMessages];
        for (var from = 0L; BrokerFixture.Require(entity.Peek(from, null, page)) is > 0 and var count; from = page[count - 1].SequenceNumber + 1)
        {
            stored.AddRange(page[..count]);
        }

        var dead = new List<OutgoingDelivery>();
        for (var from = 0L; BrokerFixture.Require(entity.DeadLetterQueue!.Peek(from, null, page)) is > 0 and var count; from = page[count - 1].SequenceNumber + 1)
        {
            dead.AddRange(page[..count]);
        }

        var info = fixture.Namespace.GetRuntimeInfo("queue")!.Value;
        await Assert.That(stored.Count).IsGreaterThan(0);
        await Assert.That(dead.Count).IsGreaterThan(0);
        await Assert.That(info.ActiveMessageCount).IsEqualTo(stored.Count);
        await Assert.That(info.DeadLetterMessageCount).IsEqualTo(dead.Count);
        await Assert.That(info.ScheduledMessageCount).IsEqualTo(0);
        await Assert.That(info.SizeInBytes).IsEqualTo(stored.Concat(dead).Sum(delivery => (long)delivery.Message.Bytes.Length));

        void Settle(Random random)
        {
            // Also tokens that were used before, which have to change nothing.
            if (locking.Deliveries is { Count: > 0 } deliveries)
            {
                var kind = random.Next(4) switch
                {
                    0 => SettlementKind.Complete,
                    1 => SettlementKind.Abandon,
                    2 => SettlementKind.Release,
                    _ => SettlementKind.DeadLetter,
                };
                entity.Settle(deliveries[random.Next(deliveries.Count)].LockToken, new Settlement(kind));
            }
        }
    }

    private static (long Count, long Ready, long Scheduled, long Size) Scan(MessageStore store)
    {
        var result = (Count: 0L, Ready: 0L, Scheduled: 0L, Size: 0L);
        for (var from = 1L; store.TryFindNext(from, out var number); from = number + 1)
        {
            store.TryGetState(number, out var state);
            result.Count++;
            result.Ready += state == StoredState.Ready ? 1 : 0;
            result.Scheduled += state == StoredState.Scheduled ? 1 : 0;
            result.Size += store[number].Message.Bytes.Length;
        }

        return result;
    }
}
