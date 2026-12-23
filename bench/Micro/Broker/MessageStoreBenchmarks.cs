using BenchmarkDotNet.Attributes;
using Route127.Azure.Broker;

namespace Route127.Bench.Micro.Broker;

/// <summary>The store of one entity, without its lock, consumers and message locks.</summary>
public class MessageStoreBenchmarks
{
    private const int Backlog = 10_000;

    private readonly EncodedMessage _message = new(SampleMessage.Encode(), default);
    private readonly EntitySize _size = new(new MemoryBudget(long.MaxValue));
    private readonly MessageStore _store;

    public MessageStoreBenchmarks() => _store = new MessageStore(_size);

    [GlobalSetup]
    public void AddBacklog()
    {
        for (var i = 0; i < Backlog; i++)
        {
            Add();
        }
    }

    /// <summary>Adds a message behind the backlog, and takes the first one through the states of a delivery.</summary>
    [Benchmark]
    public long AddLockAndRemove()
    {
        Add();
        if (!_store.TryFindReady(out var number))
        {
            throw new InvalidOperationException("The store is empty.");
        }

        _store.SetState(number, StoredState.Locked);
        _store.Remove(number);
        return number;
    }

    private void Add()
    {
        _size.TryReserve(_message.Bytes.Length, StoredMessage.OwnedOverhead, limit: long.MaxValue);
        _store.Add(_message, enqueuedTicks: 1, StoredState.Ready);
    }
}
