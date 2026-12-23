using BenchmarkDotNet.Attributes;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Filters;
using Route127.Azure.Protocol;

namespace Route127.Bench.Micro.Broker;

/// <summary>
/// Sends the sample message to a queue, and dead-letters it with the outcome that a client sends. A receiver takes it from the
/// dead-letter subqueue at once, so nothing piles up.
/// </summary>
public class DeadLetterBenchmarks
{
    private readonly EncodedMessage _message =
        MessageDecoder.TryDecode(SampleMessage.Encode(), addMissingId: false, out var item, out var error)
            ? item.Message
            : throw new InvalidOperationException($"The sample message is refused: {error}");

    private readonly byte[] _reason = EncodeInfo(hasProperty: false);
    private readonly byte[] _reasonAndProperty = EncodeInfo(hasProperty: true);
    private readonly LastLockSink _sink = new();
    private IMessageEntity _queue = null!;
    private IConsumer _consumer = null!;

    [GlobalSetup]
    public void CreateQueue()
    {
        var broker = new Azure.Broker.Broker(
            new BrokerClocks(TimeProvider.System, TimeProvider.System), new MessageRewriter(), new MessagePropertyReaderFactory(),
            new RuleCompiler());
        Require(broker.Namespace.CreateQueue(new QueueDescription("queue")).Error);
        broker.TryGetEntity("queue", out var queue);
        _queue = queue!;
        _consumer = _queue.AddConsumer(_sink, new ConsumerOptions(ReceiveMode.PeekLock)).Value!;
        broker.TryGetEntity("queue/$DeadLetterQueue", out var deadLetters);
        deadLetters!.AddConsumer(new DiscardingSink(), new ConsumerOptions(ReceiveMode.ReceiveAndDelete)).Value!
            .UpdateCredit(uint.MaxValue, drain: false);
    }

    /// <summary>The client gives neither a reason nor a description.</summary>
    [Benchmark]
    public void WithoutReason() => SendAndReject([]);

    /// <summary>The client gives a reason and a description.</summary>
    [Benchmark]
    public void WithReason() => SendAndReject(_reason);

    /// <summary>The client also changes an application property.</summary>
    [Benchmark]
    public void WithReasonAndProperty() => SendAndReject(_reasonAndProperty);

    private void SendAndReject(ReadOnlySpan<byte> info)
    {
        _consumer.UpdateCredit(1, drain: false);
        Require(_queue.Enqueue(_message, default).Error);
        var outcome = new DeliveryOutcome { Kind = OutcomeKind.Rejected, EncodedInfo = info };
        if (!DispositionMapper.TryMap(outcome, out var settlement, out var error))
        {
            Require(error);
        }

        Require(_queue.Settle(_sink.LockToken, settlement));
    }

    private static byte[] EncodeInfo(bool hasProperty)
    {
        var buffer = new byte[256];
        var writer = new AmqpWriter(buffer);
        var map = writer.BeginMap();
        writer.WriteSymbol("DeadLetterReason");
        writer.WriteString("InvalidOrder");
        writer.WriteSymbol("DeadLetterErrorDescription");
        writer.WriteString("The order has no lines.");
        if (hasProperty)
        {
            writer.WriteSymbol("attempt");
            writer.WriteInt32(2);
        }

        writer.EndMap(map, hasProperty ? 3 : 2);
        return buffer[..(int)writer.BytesWritten];
    }

    private static void Require(BrokerError error)
    {
        if (!error.IsSuccess)
        {
            throw new InvalidOperationException(error.ToString());
        }
    }

    /// <summary>Keeps the lock token of the last delivery, and allocates nothing.</summary>
    private sealed class LastLockSink : IDeliverySink
    {
        public Guid LockToken { get; private set; }

        public bool TryDeliver(in OutgoingDelivery delivery)
        {
            LockToken = delivery.LockToken;
            return true;
        }

        public void OnDrained()
        {
        }

        public void OnClosed(BrokerError reason)
        {
        }
    }
}
