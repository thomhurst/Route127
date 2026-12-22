using Route127.Azure.Broker;

namespace Route127.Testing;

/// <summary>A consumer of a <see cref="FakeMessageEntity"/>. A test delivers to it with <see cref="Deliver"/>.</summary>
public sealed class FakeConsumer(IDeliverySink sink, ConsumerOptions options) : IConsumer
{
    private readonly Lock _lock = new();
    private uint _credit;
    private bool _isDraining;
    private bool _isBlocked;
    private bool _isClosed;

    public IDeliverySink Sink { get; } = sink;

    public ConsumerOptions Options { get; } = options;

    public uint Credit
    {
        get { lock (_lock) { return _credit; } }
    }

    /// <summary>Whether a drain request waits for <see cref="CompleteDrain"/>.</summary>
    public bool IsDraining
    {
        get { lock (_lock) { return _isDraining; } }
    }

    /// <summary>Whether the sink refused a delivery and <see cref="NotifyWritable"/> has not been called since.</summary>
    public bool IsBlocked
    {
        get { lock (_lock) { return _isBlocked; } }
    }

    public bool IsClosed
    {
        get { lock (_lock) { return _isClosed; } }
    }

    /// <summary>
    /// Delivers as the broker does: under a lock, and only when the consumer is open, has credit and is not blocked. Returns
    /// whether the sink accepted the message.
    /// </summary>
    public bool Deliver(in OutgoingDelivery delivery)
    {
        lock (_lock)
        {
            if (_isClosed || _isBlocked || _credit == 0)
            {
                return false;
            }

            if (!Sink.TryDeliver(delivery))
            {
                _isBlocked = true;
                return false;
            }

            _credit--;
            return true;
        }
    }

    /// <summary>Ends a drain request: sets the credit to zero and tells the sink. Does nothing when there is no request.</summary>
    public void CompleteDrain()
    {
        lock (_lock)
        {
            if (_isDraining && !_isClosed)
            {
                _isDraining = false;
                _credit = 0;
                Sink.OnDrained();
            }
        }
    }

    public void UpdateCredit(uint credit, bool drain)
    {
        lock (_lock)
        {
            _credit = credit;
            _isDraining = drain;
        }
    }

    public void NotifyWritable()
    {
        lock (_lock)
        {
            _isBlocked = false;
        }
    }

    public void Close()
    {
        lock (_lock)
        {
            _isClosed = true;
        }
    }
}
