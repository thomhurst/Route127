using BenchmarkDotNet.Attributes;
using Route127.Azure.Broker;
using Route127.Azure.Filters;
using Route127.Azure.Protocol;

namespace Route127.Bench.Micro.Broker;

/// <summary>
/// Messages through one queue, as the protocol layer calls it: send, deliver and settle. All of them use the same stored
/// message, so the results leave out the message itself.
/// </summary>
public class QueueBenchmarks
{
    /// <summary>The messages that are in the queue or locked at the same time.</summary>
    private const int Messages = 16;

    private readonly EncodedMessage _message = new(SampleMessage.Encode(), default);
    private readonly LockTokenSink _sink = new();
    private IMessageEntity _queue = null!;
    private IConsumer _consumer = null!;

    [GlobalSetup(Target = nameof(SendAndDelete))]
    public void OpenReceiveAndDelete() => Open(ReceiveMode.ReceiveAndDelete);

    [GlobalSetup(Targets = [nameof(SendLockAndComplete), nameof(SendLockAndRelease)])]
    public void OpenPeekLock() => Open(ReceiveMode.PeekLock);

    [Benchmark(OperationsPerInvoke = Messages)]
    public void SendAndDelete() => SendAll();

    [Benchmark(OperationsPerInvoke = Messages)]
    public void SendLockAndComplete()
    {
        SendAll();
        SettleAll(SettlementKind.Complete);
    }

    /// <summary>Releases each message once before it is completed, so each one is delivered and settled twice.</summary>
    [Benchmark(OperationsPerInvoke = Messages)]
    public void SendLockAndRelease()
    {
        SendAll();
        SettleAll(SettlementKind.Release);
        _sink.Count = 0;
        _consumer.UpdateCredit(Messages, drain: false);
        CheckDelivered();
        SettleAll(SettlementKind.Complete);
    }

    private void Open(ReceiveMode mode)
    {
        var clocks = new BrokerClocks(TimeProvider.System, TimeProvider.System);
        var broker = new Azure.Broker.Broker(clocks, new MessageRewriter(), new MessagePropertyReaderFactory(), new RuleCompiler());
        broker.Namespace.CreateQueue(new QueueDescription("queue"));
        if (!broker.TryGetEntity("queue", out var queue))
        {
            throw new InvalidOperationException("The queue was not created.");
        }

        _queue = queue;
        _consumer = queue.AddConsumer(_sink, new ConsumerOptions(mode)).Value!;
    }

    private void SendAll()
    {
        _sink.Count = 0;
        _consumer.UpdateCredit(Messages, drain: false);
        for (var i = 0; i < Messages; i++)
        {
            Check(_queue.Enqueue(_message, new SendOptions()).Error);
        }

        CheckDelivered();
    }

    private void SettleAll(SettlementKind kind)
    {
        for (var i = 0; i < Messages; i++)
        {
            Check(_queue.Settle(_sink.Tokens[i], new Settlement(kind)));
        }
    }

    private void CheckDelivered()
    {
        if (_sink.Count != Messages)
        {
            throw new InvalidOperationException("A message was not delivered.");
        }
    }

    private static void Check(BrokerError error)
    {
        if (!error.IsSuccess)
        {
            throw new InvalidOperationException($"The broker refused an operation: {error}");
        }
    }

    /// <summary>Keeps the lock tokens of the last deliveries, and allocates nothing.</summary>
    private sealed class LockTokenSink : IDeliverySink
    {
        public Guid[] Tokens { get; } = new Guid[Messages];

        public int Count { get; set; }

        public bool TryDeliver(in OutgoingDelivery delivery)
        {
            Tokens[Count++] = delivery.LockToken;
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
