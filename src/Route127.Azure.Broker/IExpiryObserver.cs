namespace Route127.Azure.Broker;

/// <summary>Learns how many messages expire. Implemented by the protocol layer, for metrics.</summary>
public interface IExpiryObserver
{
    /// <summary>Tells that the time-to-live of messages ended. They are removed, or on their way to the dead-letter subqueue.</summary>
    /// <remarks>Called on any thread, without a broker lock, once for each group. Calls can overlap. Must not block.</remarks>
    /// <param name="entityPath">The path of the queue or subscription.</param>
    /// <param name="count">The number of messages, at least 1.</param>
    void OnExpired(string entityPath, int count);
}
