using Route127.Azure.Broker;
using Route127.Testing;

namespace Route127.Amqp.ProtocolTests.Management;

/// <summary>A client that gives credit and then stops reading, with the real broker behind the engine.</summary>
public class SlowReaderTests
{
    private const uint ReceiveHandle = 9;

    // The marks of the outbox.
    private const int OutboxBytes = 256 * 1024;
    private const int OutboxDeliveries = 1000;

    // What has left the outbox: 64 KB that the transport takes, and two flushes of 64 KB around that limit.
    private const int WrittenBytes = 3 * 64 * 1024;

    [Test]
    [Arguments(1_000, 1_500)]
    [Arguments(100, 6_000)]
    public async Task Locks_only_what_fits_into_the_outbox_and_leaves_the_rest_to_others(int size, int count)
    {
        var harness = new ManagementHarness();
        var stopped = new Reader((await harness.ConnectAsync()).Protocol);
        await stopped.AttachAsync(AmqpSenderSettleMode.Unsettled);
        await stopped.Protocol.SendAsync(Frames.LinkFlow(ReceiveHandle, credit: 50_000, echo: true, incomingWindow: 100_000));
        await stopped.Protocol.SkipToAsync<Flow>();

        // From here on it reads nothing.
        harness.Broker.TryGetEntity("orders", out var queue);
        for (var i = 0; i < count; i++)
        {
            await Assert.That(queue!.Enqueue(TestMessages.Create(body: Frames.Message(new byte[size])), default).Error.Code).IsEqualTo(BrokerErrorCode.None);
        }

        var other = new Reader((await harness.ConnectAsync()).Protocol);
        await other.AttachAsync(AmqpSenderSettleMode.Settled);
        var first = await other.DrainAsync();
        var locked = count - first.Count;

        await Assert.That(first.All(deliveryCount => deliveryCount == 0)).IsTrue();
        await Assert.That(locked).IsGreaterThan(0);
        await Assert.That(locked).IsLessThanOrEqualTo(Math.Min(OutboxDeliveries, OutboxBytes / size) + (WrittenBytes / size));

        // Only those locks expire. The stopped client does not get the messages again.
        harness.BrokerClock.Advance(TimeSpan.FromMinutes(1) + TimeSpan.FromSeconds(1));
        var second = await other.DrainAsync();

        await Assert.That(second.Count).IsEqualTo(locked);
        await Assert.That(second.All(deliveryCount => deliveryCount == 1)).IsTrue();
    }

    private sealed class Reader(ProtocolClient protocol)
    {
        private uint _received;

        // The transfers, and the credit that was given up.
        private uint _deliveryCount;

        public ProtocolClient Protocol { get; } = protocol;

        public async Task AttachAsync(AmqpSenderSettleMode mode)
        {
            await Protocol.SendAsync(Frames.Encode(new AmqpAttach
            {
                Name = "receiver"u8,
                Handle = ReceiveHandle,
                IsReceiver = true,
                SenderSettleMode = mode,
                Source = Frames.Source("orders"),
                Target = Frames.Target("client"),
            }));
            await Protocol.SkipToAsync<Attach>();
        }

        /// <summary>Receives until the queue has nothing more, and returns the delivery count of each message.</summary>
        public async Task<List<uint>> DrainAsync()
        {
            var deliveryCounts = new List<uint>();
            int before;
            do
            {
                // A drain ends early when the outbox is full.
                before = deliveryCounts.Count;
                await DrainOnceAsync(deliveryCounts);
            }
            while (deliveryCounts.Count > before);

            return deliveryCounts;
        }

        private async Task DrainOnceAsync(List<uint> deliveryCounts)
        {
            const uint Credit = 300;
            await Protocol.SendAsync(Frames.LinkFlow(
                ReceiveHandle, Credit, _deliveryCount, drain: true, nextIncomingId: _received + 1, incomingWindow: 100_000));
            while (true)
            {
                var frame = await Protocol.ReadAnyAsync();
                if (frame.Code == AmqpDescriptor.Flow)
                {
                    _deliveryCount = Flow.Decode(frame).DeliveryCount!.Value;
                    return;
                }

                _received++;
                deliveryCounts.Add(GetDeliveryCount(Transfer.Decode(frame).Payload));
            }
        }

        private static uint GetDeliveryCount(ReadOnlySpan<byte> message)
        {
            var header = SectionScanner.Scan(message).Header;
            return header.IsEmpty ? 0 : AmqpMessageHeader.Decode(header.Slice(message)).DeliveryCount;
        }
    }
}
