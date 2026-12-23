using Route127.Azure.Broker;

namespace Route127.Bench.Micro.Broker;

/// <summary>Counts the messages, and allocates nothing.</summary>
internal sealed class CountingSink : IDeliverySink
{
    private int _count;

    /// <summary>The messages since it was set to 0. A forwarder can add to it while the benchmark reads it.</summary>
    public int Count
    {
        get => Volatile.Read(ref _count);
        set => Volatile.Write(ref _count, value);
    }

    // One at a time, under the lock of the entity.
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
