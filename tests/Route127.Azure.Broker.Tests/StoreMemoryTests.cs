using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

public class StoreMemoryTests
{
    private const int PayloadSize = 1100;

    // The array header and length, on a 64-bit runtime.
    private const int ArrayOverhead = 24;

    [Test]
    public async Task Segments_are_freed_after_a_million_messages()
    {
        var fixture = new EntityFixture();
        var consumer = fixture.AddConsumer(new AcceptingSink());
        fixture.SendMany(1);
        consumer.UpdateCredit(1, drain: false);
        var idle = fixture.Entity.SegmentCount;

        for (var round = 0; round < 100; round++)
        {
            fixture.SendMany(10_000);
            await Assert.That(fixture.Entity.SegmentCount).IsGreaterThanOrEqualTo(10);
            consumer.UpdateCredit(10_000, drain: false);
        }

        await Assert.That(fixture.Peek()).IsEmpty();
        await Assert.That(fixture.Entity.SegmentCount).IsEqualTo(idle);
    }

    [Test]
    public async Task Empty_store_does_not_keep_the_capacity_of_its_peak()
    {
        const int Segments = 100;
        var store = new MessageStore(TestSize.Create());
        var idle = store.SegmentCapacity;
        var message = TestMessages.CreateText();
        for (var i = 0; i < Segments * MessageSegment.SlotCount; i++)
        {
            store.Add(message, 0, StoredState.Ready);
        }

        await Assert.That(store.SegmentCapacity).IsGreaterThanOrEqualTo(Segments);

        while (store.TryFindReady(out var number))
        {
            store.Remove(number);
        }

        await Assert.That(store.SegmentCapacity).IsEqualTo(idle);
    }

    [Test]
    public async Task Store_with_one_message_per_segment_stays_small()
    {
        const int Remaining = 500;
        var store = new MessageStore(TestSize.Create());
        var message = TestMessages.CreateText();

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var number = 1L; number <= Remaining * MessageSegment.SlotCount; number++)
        {
            store.Add(message, 0, StoredState.Ready);
            if (number % MessageSegment.SlotCount != 0)
            {
                store.Remove(number);
            }
        }

        // Nothing but the spare segment and block is ever freed, so what was allocated is what the store holds.
        var perMessage = (GC.GetAllocatedBytesForCurrentThread() - before) / Remaining;
        TestContext.Current!.Output.WriteLine($"{perMessage} bytes for a segment with one message");
        await Assert.That(store.ReadyCount).IsEqualTo(Remaining);
        await Assert.That(store.SegmentCount).IsBetween(Remaining, Remaining + 1);
        await Assert.That(perMessage).IsLessThanOrEqualTo(3072);
    }

    [Test]
    [Arguments(1)]
    [Arguments(100_000)]
    public async Task Message_costs_at_most_200_bytes_more_than_its_payload(int backlog)
    {
        const int Messages = 100_000;
        var fixture = new EntityFixture();
        var consumer = fixture.AddConsumer(new AcceptingSink());
        SendAndReceive(1);

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var sent = 0; sent < Messages; sent += backlog)
        {
            SendAndReceive(backlog);
        }

        var perMessage = (double)(GC.GetAllocatedBytesForCurrentThread() - before) / Messages;
        TestContext.Current!.Output.WriteLine(
            $"{perMessage:F1} bytes per message of {PayloadSize} bytes, sent and received with a backlog of {backlog}");
        await Assert.That(perMessage).IsBetween(PayloadSize + ArrayOverhead, PayloadSize + 200);

        void SendAndReceive(int count)
        {
            for (var i = 0; i < count; i++)
            {
                var payload = GC.AllocateUninitializedArray<byte>(PayloadSize);
                fixture.Entity.Enqueue(new EncodedMessage(payload, default), default);
            }

            consumer.UpdateCredit((uint)count, drain: false);
        }
    }

    [Test]
    public async Task Store_and_dispatch_allocate_nothing_when_messages_come_and_go()
    {
        var fixture = new EntityFixture();
        var message = TestMessages.CreateText();
        fixture.AddConsumer(new AcceptingSink(), credit: uint.MaxValue);
        fixture.Send(message);

        const int Messages = 100_000;
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < Messages; i++)
        {
            fixture.Entity.Enqueue(message, default);
        }

        // While other tests run, the counter sometimes jumps once by less than 8 KB, however many messages there are. An
        // allocation per message would be at least 24 bytes, so an average below one byte proves that there is none.
        var perMessage = (double)(GC.GetAllocatedBytesForCurrentThread() - before) / Messages;
        await Assert.That(perMessage).IsLessThan(1);
    }

    private sealed class AcceptingSink : IDeliverySink
    {
        public bool TryDeliver(in OutgoingDelivery delivery) => true;

        public void OnDrained()
        {
        }

        public void OnClosed(BrokerError reason)
        {
        }
    }
}
