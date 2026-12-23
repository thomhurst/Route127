using BenchmarkDotNet.Attributes;
using Route127.Azure.Broker;
using Route127.Azure.Filters;
using Route127.Azure.Protocol;

namespace Route127.Bench.Micro.Broker;

/// <summary>
/// Forwards the sample message to a queue, whose receiver takes it at once. Each call sends one batch and waits until all of it
/// has arrived, so the time includes the send and the starts of the forwarder on the thread pool.
/// </summary>
public class ForwardingBenchmarks
{
    /// <summary>
    /// Enough that the start of a sleeping thread, which can take as long as hundreds of messages, is a small part of the time.
    /// The batch is stored in one step and in whole blocks, and is gone before the next one. What a call allocates therefore does
    /// not depend on the speed of the forwarder. It includes the blocks of the source, except the one that the source keeps.
    /// </summary>
    private const int Messages = 8 * MessageSegment.BlockSize;

    // Only ends a call that would never return.
    private static readonly TimeSpan HangLimit = TimeSpan.FromMinutes(5);

    private readonly EnqueueItem[] _items = new EnqueueItem[Messages];
    private readonly long[] _sequenceNumbers = new long[Messages];
    private readonly CountingSink _sink = new();
    private IMessageEntity _entity = null!;
    private MessageEntity _source = null!;

    [GlobalSetup(Target = nameof(QueueToQueue))]
    public void OpenQueue()
    {
        var broker = CreateBroker();
        Check(broker.Namespace.CreateQueue(new QueueDescription("source") { ForwardTo = "destination" }).Error);
        Open(broker, "source", "source");
    }

    [GlobalSetup(Target = nameof(SubscriptionToQueue))]
    public void OpenSubscription()
    {
        var broker = CreateBroker();
        Check(broker.Namespace.CreateTopic(new TopicDescription("topic")).Error);
        Check(broker.Namespace.CreateSubscription(new SubscriptionDescription("topic", "s") { ForwardTo = "destination" }, null).Error);
        Open(broker, "topic", "topic/Subscriptions/s");
    }

    [Benchmark(OperationsPerInvoke = Messages)]
    public void QueueToQueue() => SendAndWait();

    /// <summary>Sends to the topic of the subscription.</summary>
    [Benchmark(OperationsPerInvoke = Messages)]
    public void SubscriptionToQueue() => SendAndWait();

    private Azure.Broker.Broker CreateBroker()
    {
        // Decoded, because the forwarder reads the properties of the message.
        if (!MessageDecoder.TryDecode(SampleMessage.Encode(), addMissingId: false, out var item, out var error))
        {
            throw new InvalidOperationException($"The sample message is refused: {error}");
        }

        Array.Fill(_items, item);
        var broker = new Azure.Broker.Broker(
            new BrokerClocks(TimeProvider.System, TimeProvider.System), new MessageRewriter(), new MessagePropertyReaderFactory(),
            new RuleCompiler());
        Check(broker.Namespace.CreateQueue(new QueueDescription("destination")).Error);

        return broker;
    }

    private void Open(Azure.Broker.Broker broker, string path, string sourcePath)
    {
        broker.TryGetEntity("destination", out var destination);
        var consumer = destination!.AddConsumer(_sink, new ConsumerOptions(ReceiveMode.ReceiveAndDelete));
        Check(consumer.Error);
        consumer.Value!.UpdateCredit(uint.MaxValue, drain: false);
        broker.TryGetEntity(path, out var entity);
        _entity = entity!;
        broker.TryGetEntity(sourcePath, out var source);
        _source = (MessageEntity)source!;

        // The first call also creates what later ones use again.
        SendAndWait();
    }

    private void SendAndWait()
    {
        _sink.Count = 0;
        Check(_entity.EnqueueBatch(_items, _sequenceNumbers));

        // The forwarder removes a message from the source after it has delivered it. The source is only asked at the end, because
        // that takes the lock that the forwarder needs.
        var start = Environment.TickCount64;
        var spinner = new SpinWait();
        while (_sink.Count < Messages || _source.GetMessageCounts().Active > 0)
        {
            if (Environment.TickCount64 - start > HangLimit.TotalMilliseconds)
            {
                throw new InvalidOperationException($"Only {_sink.Count} of {Messages} messages arrived. {_source.GetMessageCounts()}");
            }

            // Never sleeps, because a sleep would take longer than the forwarder.
            spinner.SpinOnce(sleep1Threshold: -1);
        }
    }

    private static void Check(BrokerError error)
    {
        if (!error.IsSuccess)
        {
            throw new InvalidOperationException($"The broker refused an operation: {error}");
        }
    }

    /// <summary>Counts the messages, and allocates nothing.</summary>
    private sealed class CountingSink : IDeliverySink
    {
        private int _count;

        /// <summary>The messages since it was set to 0. The forwarder adds to it while the benchmark reads it.</summary>
        public int Count
        {
            get => Volatile.Read(ref _count);
            set => Volatile.Write(ref _count, value);
        }

        // One at a time, under the lock of the destination.
        public bool TryDeliver(in OutgoingDelivery delivery)
        {
            Count++;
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
