namespace Route127.Azure.Broker;

/// <summary>
/// The consumers that an entity removed. The entity removes them under its lock, and whoever caused it calls
/// <see cref="Notify"/> after releasing every lock.
/// </summary>
internal readonly record struct ClosedConsumers(Consumer[] Consumers, BrokerError Reason)
{
    /// <summary>No consumers.</summary>
    public static ClosedConsumers None => new([], default);

    /// <summary>Tells each sink that its consumer is gone. Called without any broker lock.</summary>
    public void Notify()
    {
        foreach (var consumer in Consumers)
        {
            consumer.Sink.OnClosed(Reason);
        }
    }
}
