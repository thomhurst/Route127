using BenchmarkDotNet.Attributes;
using Route127.Azure.Broker;
using Route127.Azure.Filters;
using Route127.Azure.Protocol;

namespace Route127.Bench.Micro.Broker;

/// <summary>
/// One request to delete messages. It holds the entity lock for almost all of its time, so other clients of the queue can have to
/// wait for it.
/// </summary>
public class BatchDeleteBenchmarks
{
    /// <summary>
    /// A little more than the 500 that the protocol layer allows. A multiple of <see cref="MessageSegment.BlockSize"/>, so that every
    /// call needs the same memory.
    /// </summary>
    private const int Messages = 8 * MessageSegment.BlockSize;

    /// <summary>Newer messages, which a request has to look at when it does not find enough older ones.</summary>
    private const int Backlog = 1_000;

    private readonly EncodedMessage _message = new(SampleMessage.Encode(), default);
    private IMessageEntity _queue = null!;
    private IMessageEntity _backlog = null!;

    [GlobalSetup]
    public void Open()
    {
        var clocks = new BrokerClocks(TimeProvider.System, TimeProvider.System);
        var broker = new Azure.Broker.Broker(clocks, new MessageRewriter(), new MessagePropertyReaderFactory(), new RuleCompiler());
        _queue = Create(broker, "queue");
        _backlog = Create(broker, "backlog");
        Send(_backlog, Backlog);

        // The first call also creates what later ones use again.
        SendAndDelete();
    }

    /// <summary>
    /// Sends messages and deletes them, because a benchmark cannot delete the same ones twice. The memory is that of storing them.
    /// </summary>
    [Benchmark]
    public void SendAndDelete()
    {
        Send(_queue, Messages);
        Delete(_queue, DateTimeOffset.MaxValue, Messages);
    }

    /// <summary>The longest search: every message is active, and none is old enough.</summary>
    [Benchmark]
    public void FindNothingInBacklog() => Delete(_backlog, DateTimeOffset.UnixEpoch, expected: 0);

    private static IMessageEntity Create(Azure.Broker.Broker broker, string name)
    {
        broker.Namespace.CreateQueue(new QueueDescription(name));

        return broker.TryGetEntity(name, out var queue) ? queue : throw new InvalidOperationException("The queue was not created.");
    }

    private void Send(IMessageEntity queue, int count)
    {
        for (var i = 0; i < count; i++)
        {
            Check(queue.Enqueue(_message, new SendOptions()).Error);
        }
    }

    private static void Delete(IMessageEntity queue, DateTimeOffset enqueuedBefore, int expected)
    {
        var result = queue.DeleteMessages(Messages, enqueuedBefore, sessionId: null);
        Check(result.Error);
        if (result.Value != expected)
        {
            throw new InvalidOperationException($"The broker deleted {result.Value} messages.");
        }
    }

    private static void Check(BrokerError error)
    {
        if (!error.IsSuccess)
        {
            throw new InvalidOperationException($"The broker refused an operation: {error}");
        }
    }
}
