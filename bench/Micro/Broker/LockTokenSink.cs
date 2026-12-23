using Route127.Azure.Broker;

namespace Route127.Bench.Micro.Broker;

/// <summary>Keeps the lock tokens of the last deliveries, and allocates nothing for a delivery.</summary>
/// <param name="capacity">The most deliveries before <see cref="Count"/> is set to 0 again.</param>
internal sealed class LockTokenSink(int capacity) : IDeliverySink
{
    public Guid[] Tokens { get; } = new Guid[capacity];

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
