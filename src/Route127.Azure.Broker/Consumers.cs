namespace Route127.Azure.Broker;

/// <summary>What happens to a message when a consumer receives it.</summary>
public enum ReceiveMode : byte
{
    /// <summary>The message is locked until it is settled or the lock ends.</summary>
    PeekLock,

    /// <summary>The message is removed as soon as the sink accepts it.</summary>
    ReceiveAndDelete,
}

/// <summary>The settings of a consumer.</summary>
/// <param name="Mode">The receive mode.</param>
/// <param name="Session">The lock of the session to receive from. Null for an entity that does not require sessions.</param>
public readonly record struct ConsumerOptions(ReceiveMode Mode, ISessionLock? Session = null);

/// <summary>One receiver of an entity. Implemented by the broker and called by the protocol layer.</summary>
/// <remarks>
/// Every member is thread-safe and does not block. The members take the entity lock, so do not call them from
/// <see cref="IDeliverySink.TryDeliver"/> or <see cref="IDeliverySink.OnDrained"/>.
/// </remarks>
public interface IConsumer
{
    /// <summary>Replaces the number of messages that the consumer can receive.</summary>
    /// <remarks>
    /// Called on any thread, normally the read loop of a connection. Available messages are delivered before it returns.
    /// </remarks>
    /// <param name="credit">The new number. Each accepted delivery uses one.</param>
    /// <param name="drain">
    /// When true, the entity delivers what it can, sets the credit to zero and calls <see cref="IDeliverySink.OnDrained"/>.
    /// </param>
    void UpdateCredit(uint credit, bool drain);

    /// <summary>
    /// Tells that the sink can accept deliveries again. A consumer whose sink refused a delivery is skipped until then.
    /// </summary>
    /// <remarks>Called on any thread, without an outbox lock. Available messages are delivered before it returns.</remarks>
    void NotifyWritable();

    /// <summary>
    /// Removes the consumer. No delivery starts after it returns. Locked messages stay locked, and calling it again does
    /// nothing.
    /// </summary>
    /// <remarks>Called on any thread. Does not call <see cref="IDeliverySink.OnClosed"/>.</remarks>
    void Close();
}

/// <summary>Receives the messages of one consumer. Implemented by the protocol layer and called by the broker.</summary>
public interface IDeliverySink
{
    /// <summary>
    /// Accepts a delivery, or returns false when there is no room. After false the message stays available, no lock
    /// starts, no credit is used, and the consumer is skipped until <see cref="IConsumer.NotifyWritable"/>.
    /// </summary>
    /// <remarks>
    /// Called on any thread while the entity lock is held, so calls for one consumer never overlap and their order is the
    /// order of the messages. It may only append to a queue, under the outbox lock. It must not block, log, throw or call
    /// the broker.
    /// </remarks>
    bool TryDeliver(in OutgoingDelivery delivery);

    /// <summary>Tells that no more deliveries follow for a drain request.</summary>
    /// <remarks>Called after the last of those deliveries, under the same rules as <see cref="TryDeliver"/>.</remarks>
    void OnDrained();

    /// <summary>
    /// Tells that the broker removed the consumer, because its entity was deleted or disabled or its session lock ended.
    /// </summary>
    /// <remarks>
    /// Called at most once, on any thread, for example that of a timer. No broker lock is held, so it may call the broker.
    /// It must not block or throw.
    /// </remarks>
    void OnClosed(BrokerError reason);
}

/// <summary>The ways to settle a locked message.</summary>
public enum SettlementKind : byte
{
    /// <summary>Removes the message.</summary>
    Complete,

    /// <summary>Makes the message available again and counts a failed delivery.</summary>
    Abandon,

    /// <summary>Sets the message aside, to be received by sequence number.</summary>
    Defer,

    /// <summary>Moves the message to the dead-letter subqueue.</summary>
    DeadLetter,

    /// <summary>Makes the message available again without counting a failed delivery.</summary>
    Release,
}

/// <summary>How to settle a message.</summary>
/// <param name="Kind">The way to settle.</param>
public readonly record struct Settlement(SettlementKind Kind)
{
    /// <summary>Changes to the properties of the message, or null. Not used by <see cref="SettlementKind.Complete"/>.</summary>
    public IReadOnlyList<PropertyChange>? PropertiesToModify { get; init; }

    /// <summary>For <see cref="SettlementKind.DeadLetter"/>: the reason, or null.</summary>
    public string? DeadLetterReason { get; init; }

    /// <summary>For <see cref="SettlementKind.DeadLetter"/>: the description, or null.</summary>
    public string? DeadLetterDescription { get; init; }

    /// <summary>The session that the client named in its request, or null.</summary>
    public string? SessionId { get; init; }
}
