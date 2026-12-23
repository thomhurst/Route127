using BenchmarkDotNet.Attributes;
using Route127.Azure.Broker;
using Route127.Azure.Filters;
using Route127.Azure.Protocol;

namespace Route127.Bench.Micro.Broker;

/// <summary>
/// Sends messages to a queue or a topic that detects duplicates, with a receiver that takes every message at once. The
/// clock moves 1 ms for each new message, so the history stays at 20,000 ids: each send adds one and removes an expired one.
/// </summary>
public class DuplicateDetectionBenchmarks
{
    private const int BatchSize = 100;

    // Almost the largest batch whose lists a topic keeps for the next send.
    private const int LargeBatchSize = 4_000;

    // The shortest window that Azure Service Bus allows.
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(20);

    // More ids than fit in the window, so that an id is free again when it is its turn. A multiple of the batch size.
    private readonly EnqueueItem[] _items = new EnqueueItem[40_000];
    private readonly long[] _sequenceNumbers = new long[BatchSize];
    private readonly ManualClock _clock = new();
    private IMessageEntity _entity = null!;
    private int _next;

    [GlobalSetup(Targets = [nameof(SendToQueue), nameof(SendDuplicateToQueue), nameof(SendBatchToQueue)])]
    public void OpenQueue()
    {
        var broker = CreateBroker();
        Check(broker.Namespace.CreateQueue(
            new QueueDescription("queue") { RequiresDuplicateDetection = true, DuplicateDetectionHistoryTimeWindow = Window }).Error);
        Open(broker, "queue", "queue");
    }

    [GlobalSetup(Targets = [nameof(SendToTopic), nameof(SendDuplicateToTopic), nameof(SendBatchToTopic)])]
    public void OpenTopic()
    {
        var broker = CreateBroker();
        Check(broker.Namespace.CreateTopic(
            new TopicDescription("topic") { RequiresDuplicateDetection = true, DuplicateDetectionHistoryTimeWindow = Window }).Error);
        Check(broker.Namespace.CreateSubscription(new SubscriptionDescription("topic", "s"), null).Error);
        Open(broker, "topic", "topic/Subscriptions/s");
    }

    [GlobalSetup(Target = nameof(SendToTopicAfterLargeBatch))]
    public void OpenTopicAndSendLargeBatch()
    {
        OpenTopic();
        _clock.Advance(LargeBatchSize);
        Check(_entity.EnqueueBatch(_items.AsSpan(0, LargeBatchSize), new long[LargeBatchSize]));
        _next = LargeBatchSize;
    }

    [Benchmark]
    public void SendToQueue() => SendNext();

    [Benchmark]
    public void SendToTopic() => SendNext();

    /// <summary>Shows whether a large batch makes the small sends after it slower.</summary>
    [Benchmark]
    public void SendToTopicAfterLargeBatch() => SendNext();

    [Benchmark]
    public void SendDuplicateToQueue() => SendLast();

    [Benchmark]
    public void SendDuplicateToTopic() => SendLast();

    [Benchmark(OperationsPerInvoke = BatchSize)]
    public void SendBatchToQueue() => SendBatch();

    [Benchmark(OperationsPerInvoke = BatchSize)]
    public void SendBatchToTopic() => SendBatch();

    private void SendLast()
    {
        // The last id that was sent. It stays known, because the clock does not move here.
        ref readonly var item = ref _items[(_next + _items.Length - 1) % _items.Length];
        Check(_entity.Enqueue(item.Message, item.Options).Error);
    }

    private void SendBatch()
    {
        _next -= _next % BatchSize;
        _clock.Advance(BatchSize);
        Check(_entity.EnqueueBatch(_items.AsSpan(_next, BatchSize), _sequenceNumbers));
        _next = (_next + BatchSize) % _items.Length;
    }

    private Azure.Broker.Broker CreateBroker()
    {
        var message = new EncodedMessage(SampleMessage.Encode(), default);
        for (var i = 0; i < _items.Length; i++)
        {
            _items[i] = new EnqueueItem(message, new SendOptions { MessageId = new Guid(i, 0, 0, new byte[8]).ToString() });
        }

        return new Azure.Broker.Broker(
            new BrokerClocks(_clock, _clock), new MessageRewriter(), new MessagePropertyReaderFactory(), new RuleCompiler());
    }

    private void Open(Azure.Broker.Broker broker, string path, string receiverPath)
    {
        broker.TryGetEntity(receiverPath, out var receiver);
        var consumer = receiver!.AddConsumer(new DiscardingSink(), new ConsumerOptions(ReceiveMode.ReceiveAndDelete));
        Check(consumer.Error);
        consumer.Value!.UpdateCredit(uint.MaxValue, drain: false);
        broker.TryGetEntity(path, out var entity);
        _entity = entity!;

        // Fills the history, so that no benchmark measures how it grows.
        for (var i = 0; i < _items.Length; i++)
        {
            SendNext();
        }
    }

    private void SendNext()
    {
        _clock.Advance(1);
        ref readonly var item = ref _items[_next];
        Check(_entity.Enqueue(item.Message, item.Options).Error);
        _next = (_next + 1) % _items.Length;
    }

    private static void Check(BrokerError error)
    {
        if (!error.IsSuccess)
        {
            throw new InvalidOperationException($"The broker refused an operation: {error}");
        }
    }

    /// <summary>A clock that only the benchmark moves. Its timers never ring, because a send removes the expired ids.</summary>
    private sealed class ManualClock : TimeProvider
    {
        private long _ticks = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero).UtcTicks;

        public void Advance(int milliseconds) => _ticks += milliseconds * TimeSpan.TicksPerMillisecond;

        public override DateTimeOffset GetUtcNow() => new(_ticks, TimeSpan.Zero);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) => new SilentTimer();

        private sealed class SilentTimer : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;

            public void Dispose()
            {
            }

            public ValueTask DisposeAsync() => default;
        }
    }

    private sealed class DiscardingSink : IDeliverySink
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
