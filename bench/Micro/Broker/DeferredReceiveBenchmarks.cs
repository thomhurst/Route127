using BenchmarkDotNet.Attributes;
using Route127.Azure.Broker;
using Route127.Azure.Filters;
using Route127.Azure.Protocol;

namespace Route127.Bench.Micro.Broker;

/// <summary>
/// Receives as many deferred messages by sequence number as one request can ask for. The entity lock is held for almost all of
/// this time, so the time of one call, which is <see cref="Messages"/> times the result, is how long other clients of the queue
/// can have to wait.
/// </summary>
/// <remarks>
/// A receive changes the messages, so each iteration measures one call. The memory is that of the locks, for which the queue has
/// to make room again each time.
/// </remarks>
[InvocationCount(1, 1)]
public class DeferredReceiveBenchmarks
{
    /// <summary>The limit of the protocol layer for one request.</summary>
    private const int Messages = 10_000;

    private readonly EncodedMessage _message = new(SampleMessage.Encode(), default);
    private readonly DeferringSink _sink = new();
    private readonly long[] _sequenceNumbers = new long[Messages];
    private readonly OutgoingDelivery[] _received = new OutgoingDelivery[Messages];
    private IMessageEntity _queue = null!;
    private IConsumer _consumer = null!;

    [Params(ReceiveMode.PeekLock, ReceiveMode.ReceiveAndDelete)]
    public ReceiveMode Mode { get; set; }

    [GlobalSetup]
    public void Open()
    {
        var clocks = new BrokerClocks(TimeProvider.System, TimeProvider.System);
        var broker = new Azure.Broker.Broker(clocks, new MessageRewriter(), new MessagePropertyReaderFactory(), new RuleCompiler());

        // The longest lock, so that none ends during an iteration.
        broker.Namespace.CreateQueue(new QueueDescription("queue") { LockDuration = TimeSpan.FromMinutes(5) });
        if (!broker.TryGetEntity("queue", out var queue))
        {
            throw new InvalidOperationException("The queue was not created.");
        }

        _queue = queue;
        _consumer = queue.AddConsumer(_sink, new ConsumerOptions(ReceiveMode.PeekLock)).Value!;
    }

    /// <summary>Puts new deferred messages into the empty queue.</summary>
    [IterationSetup]
    public void Defer()
    {
        _sink.Count = 0;
        _consumer.UpdateCredit(Messages, drain: false);
        for (var i = 0; i < Messages; i++)
        {
            Check(_queue.Enqueue(_message, new SendOptions()).Error);
        }

        if (_sink.Count != Messages)
        {
            throw new InvalidOperationException("A message was not delivered.");
        }

        for (var i = 0; i < Messages; i++)
        {
            _sequenceNumbers[i] = _sink.Deliveries[i].SequenceNumber;
            Check(_queue.Settle(_sink.Deliveries[i].LockToken, new Settlement(SettlementKind.Defer)));
        }
    }

    [IterationCleanup]
    public void Complete()
    {
        if (Mode == ReceiveMode.PeekLock)
        {
            foreach (var delivery in _received)
            {
                Check(_queue.Settle(delivery.LockToken, new Settlement(SettlementKind.Complete)));
            }
        }
    }

    [Benchmark(OperationsPerInvoke = Messages)]
    public void ReceiveBySequenceNumber() => Check(_queue.ReceiveBySequenceNumber(_sequenceNumbers, Mode, sessionId: null, _received).Error);

    private static void Check(BrokerError error)
    {
        if (!error.IsSuccess)
        {
            throw new InvalidOperationException($"The broker refused an operation: {error}");
        }
    }

    /// <summary>Keeps the deliveries, so that they can be deferred.</summary>
    private sealed class DeferringSink : IDeliverySink
    {
        public OutgoingDelivery[] Deliveries { get; } = new OutgoingDelivery[Messages];

        public int Count { get; set; }

        public bool TryDeliver(in OutgoingDelivery delivery)
        {
            Deliveries[Count++] = delivery;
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
