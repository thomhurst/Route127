using Route127.Azure.Broker;

namespace Route127.Bench.Micro.Broker;

/// <summary>Takes every message and keeps nothing.</summary>
internal sealed class DiscardingSink : IDeliverySink
{
    public bool TryDeliver(in OutgoingDelivery delivery) => true;

    public void OnDrained()
    {
    }

    public void OnClosed(BrokerError reason)
    {
    }
}
