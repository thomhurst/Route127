using BenchmarkDotNet.Attributes;
using Route127.Azure.Broker;

namespace Route127.Bench.Micro.Broker;

/// <summary>The store of one entity, without its lock, consumers and message locks.</summary>
public class MessageStoreBenchmarks
{
    private const int Backlog = 10_000;

    private readonly EncodedMessage _message = new(SampleMessage.Encode(), default);
    private readonly MessageStore _store = new();

    [GlobalSetup]
    public void AddBacklog()
    {
        for (var i = 0; i < Backlog; i++)
        {
            _store.Add(_message, enqueuedTicks: 1, StoredState.Ready);
        }
    }

    /// <summary>Adds a message behind the backlog, and takes the first one through the states of a delivery.</summary>
    [Benchmark]
    public long AddLockAndRemove()
    {
        _store.Add(_message, enqueuedTicks: 1, StoredState.Ready);
        if (!_store.TryFindReady(out var number))
        {
            throw new InvalidOperationException("The store is empty.");
        }

        _store.SetState(number, StoredState.Locked);
        _store.Remove(number);
        return number;
    }
}
