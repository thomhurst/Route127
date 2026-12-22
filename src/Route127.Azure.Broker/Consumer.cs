namespace Route127.Azure.Broker;

/// <summary>A consumer of a <see cref="MessageEntity"/>. The entity owns its state and changes it under the entity lock.</summary>
internal sealed class Consumer(MessageEntity entity, IDeliverySink sink, ReceiveMode mode) : IConsumer
{
    public IDeliverySink Sink { get; } = sink;

    public ReceiveMode Mode { get; } = mode;

    /// <summary>The number of messages that the consumer can still receive.</summary>
    public uint Credit { get; set; }

    /// <summary>Whether the sink refused a delivery and has not reported room since.</summary>
    public bool IsBlocked { get; set; }

    public bool IsClosed { get; set; }

    /// <summary>The lock of the session to receive from. Null for an entity that does not require sessions, and after closing.</summary>
    public SessionLock? SessionLock { get; set; }

    /// <summary>The neighbours in <see cref="WaitingConsumers"/>, which alone uses these three members.</summary>
    public Consumer? Previous { get; set; }

    public Consumer? Next { get; set; }

    public bool IsWaiting { get; set; }

    public void UpdateCredit(uint credit, bool drain) => entity.UpdateCredit(this, credit, drain);

    public void NotifyWritable() => entity.NotifyWritable(this);

    public void Close() => entity.Close(this);
}
