using Route127.Azure.Broker;

namespace Route127.Testing;

/// <summary>Records the deliveries of a consumer. Can refuse them, to simulate a slow client.</summary>
public sealed class RecordingDeliverySink : IDeliverySink
{
    private readonly Lock _lock = new();
    private readonly List<OutgoingDelivery> _deliveries = [];
    private readonly List<BrokerError> _closedReasons = [];
    private int _capacity = int.MaxValue;
    private int _refusals;
    private int _drainedCalls;

    /// <summary>
    /// The number of deliveries that the sink still accepts. Each one uses one. Zero refuses all. After raising it, call
    /// <see cref="IConsumer.NotifyWritable"/>, as the protocol layer does.
    /// </summary>
    public int Capacity
    {
        get { lock (_lock) { return _capacity; } }
        set { lock (_lock) { _capacity = value; } }
    }

    /// <summary>The accepted deliveries, without those that were refused.</summary>
    public IReadOnlyList<OutgoingDelivery> Deliveries
    {
        get { lock (_lock) { return [.. _deliveries]; } }
    }

    public int Refusals
    {
        get { lock (_lock) { return _refusals; } }
    }

    public int DrainedCalls
    {
        get { lock (_lock) { return _drainedCalls; } }
    }

    /// <summary>The reasons of all <see cref="OnClosed"/> calls. A correct broker makes at most one.</summary>
    public IReadOnlyList<BrokerError> ClosedReasons
    {
        get { lock (_lock) { return [.. _closedReasons]; } }
    }

    public bool TryDeliver(in OutgoingDelivery delivery)
    {
        lock (_lock)
        {
            if (_capacity <= 0)
            {
                _refusals++;
                return false;
            }

            _capacity--;
            _deliveries.Add(delivery);
            return true;
        }
    }

    public void OnDrained()
    {
        lock (_lock)
        {
            _drainedCalls++;
        }
    }

    public void OnClosed(BrokerError reason)
    {
        lock (_lock)
        {
            _closedReasons.Add(reason);
        }
    }
}
