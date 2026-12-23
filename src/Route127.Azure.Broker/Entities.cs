using System.Diagnostics.CodeAnalysis;

namespace Route127.Azure.Broker;

/// <summary>One namespace with its entities. Called by the protocol layer, the management API and the host.</summary>
/// <remarks>Thread-safe. No member blocks. Several brokers can exist in one process and share nothing.</remarks>
public interface IBroker
{
    /// <summary>Creates, changes and describes entities. The same object for the life of the broker.</summary>
    INamespaceManager Namespace { get; }

    /// <summary>Starts and ends transactions. The same object for the life of the broker.</summary>
    ITransactionManager Transactions { get; }

    /// <summary>Finds an entity.</summary>
    /// <remarks>
    /// Called on any thread. An entity that is deleted later stays safe to use: its operations return
    /// <see cref="BrokerErrorCode.EntityNotFound"/>.
    /// </remarks>
    /// <param name="path">The path of a queue, topic, subscription or subqueue, without regard to case.</param>
    /// <param name="entity">The entity, when there is one.</param>
    bool TryGetEntity(string path, [NotNullWhen(true)] out IMessageEntity? entity);
}

/// <summary>The kinds of entity that a path can name.</summary>
public enum EntityKind : byte
{
    /// <summary>A queue.</summary>
    Queue,

    /// <summary>A topic.</summary>
    Topic,

    /// <summary>A subscription of a topic.</summary>
    Subscription,

    /// <summary>The dead-letter subqueue of a queue or subscription.</summary>
    DeadLetterQueue,

    /// <summary>The subqueue for messages that could not be forwarded.</summary>
    TransferDeadLetterQueue,
}

/// <summary>An entity that stores or distributes messages. Called by the protocol layer.</summary>
/// <remarks>
/// Every member is thread-safe, synchronous and short, and takes the entity lock itself. Do not call a member while
/// holding an entity lock or a connection outbox lock, or from <see cref="IDeliverySink.TryDeliver"/> or
/// <see cref="IDeliverySink.OnDrained"/>. Before it returns, a member can call those two methods on the sink of any
/// consumer of the entity, while it holds the entity lock. A sink therefore only appends to its outbox.
/// An operation that this kind of entity does not have returns <see cref="BrokerErrorCode.NotAllowed"/> or
/// <see cref="BrokerErrorCode.NotSupported"/>.
/// <para>
/// With a transaction, an operation is checked at once and takes effect when the transaction commits. An error does not end the
/// transaction. All operations of a transaction need the same queue, or the same topic with its subscriptions, each with its
/// subqueues. Another one is <see cref="BrokerErrorCode.NotAllowed"/>.
/// </para>
/// </remarks>
public interface IMessageEntity
{
    /// <summary>The path of the entity. Constant, so any thread can read it.</summary>
    string Path { get; }

    /// <summary>The kind of the entity. Constant, so any thread can read it.</summary>
    EntityKind Kind { get; }

    /// <summary>
    /// The path of the queue or topic that a transaction with this entity covers: its own, or that of the one to which a subqueue or
    /// subscription belongs. Constant, so any thread can read it.
    /// </summary>
    string TransactionPath { get; }

    /// <summary>The sessions of the entity. Null when it does not require sessions. Constant, so any thread can read it.</summary>
    ISessionManager? Sessions { get; }

    /// <summary>
    /// Returns the size limit of one message in bytes, or the reason why a client cannot send to the entity. Both are from the
    /// same moment.
    /// </summary>
    /// <remarks>
    /// Called on any thread, when a client opens a sender or schedules messages in a request. The state can change afterwards, so
    /// a send checks it again.
    /// </remarks>
    BrokerResult<long> GetSendLimit();

    /// <summary>
    /// Stores a message. A topic gives it to each subscription whose rules match. A duplicate succeeds, but is not stored.
    /// </summary>
    /// <remarks>Called on any thread, normally the read loop of a connection. Rules are evaluated before a lock is taken.</remarks>
    SendResult Enqueue(EncodedMessage message, in SendOptions options, IBrokerTransaction? transaction = null);

    /// <summary>Stores all messages, or none when it returns an error.</summary>
    /// <remarks>Called on any thread, normally the read loop of a connection. Keeps neither span.</remarks>
    /// <param name="items">The messages, in order.</param>
    /// <param name="sequenceNumbers">
    /// Receives one number per item, as <see cref="SendResult.SequenceNumber"/>. Must be at least as long as <paramref name="items"/>.
    /// </param>
    /// <param name="transaction">The transaction, or null.</param>
    BrokerError EnqueueBatch(ReadOnlySpan<EnqueueItem> items, Span<long> sequenceNumbers, IBrokerTransaction? transaction = null);

    /// <summary>
    /// Removes scheduled messages before they become active: all of them, or none when it returns an error. A message has another
    /// number once it is active, so this then no longer finds it.
    /// </summary>
    /// <remarks>Called on any thread. Does not keep the span.</remarks>
    /// <param name="sequenceNumbers">The numbers from the send. At least one. A number that occurs twice counts once.</param>
    /// <param name="transaction">The transaction, or null.</param>
    BrokerError CancelScheduled(ReadOnlySpan<long> sequenceNumbers, IBrokerTransaction? transaction = null);

    /// <summary>
    /// Stores a message that goes to another entity after the transaction commits. Called on the entity that a client
    /// sends "via".
    /// </summary>
    /// <remarks>
    /// Called on any thread. The destination must exist now. When it cannot take the message later, the message goes to the
    /// transfer dead-letter subqueue of this entity. The result has no sequence number.
    /// </remarks>
    SendResult EnqueueTransfer(string destinationPath, EncodedMessage message, in SendOptions options, IBrokerTransaction transaction);

    /// <summary>Does the same as <see cref="EnqueueTransfer"/> for all messages, or for none when it returns an error.</summary>
    /// <remarks>Called on any thread. Does not keep the span.</remarks>
    BrokerError EnqueueTransferBatch(string destinationPath, ReadOnlySpan<EnqueueItem> items, IBrokerTransaction transaction);

    /// <summary>Adds a consumer, without credit. It receives messages after <see cref="IConsumer.UpdateCredit"/>.</summary>
    /// <remarks>Called on any thread.</remarks>
    /// <param name="sink">Receives the messages.</param>
    /// <param name="options">The receive mode, and the session lock when the entity requires sessions.</param>
    BrokerResult<IConsumer> AddConsumer(IDeliverySink sink, in ConsumerOptions options);

    /// <summary>Settles a locked message. Needs only the lock token, so it also works after the link has ended.</summary>
    /// <remarks>
    /// Called on any thread. Changed properties are applied outside the entity lock, and the lock token is checked again
    /// afterwards. With a transaction, the message stays locked until the transaction ends, also when the time of the lock is over.
    /// Settling it again meanwhile is <see cref="BrokerErrorCode.NotAllowed"/>.
    /// </remarks>
    BrokerError Settle(Guid lockToken, in Settlement settlement, IBrokerTransaction? transaction = null);

    /// <summary>Extends the lock of a message and returns its new end.</summary>
    /// <remarks>Called on any thread.</remarks>
    BrokerResult<DateTimeOffset> RenewLock(Guid lockToken);

    /// <summary>Reads messages without locking or changing them, in ascending sequence number.</summary>
    /// <remarks>Called on any thread. Does not keep the span.</remarks>
    /// <param name="fromSequenceNumber">The first number to include.</param>
    /// <param name="sessionId">Only messages of this session, or null for all.</param>
    /// <param name="destination">Receives the messages. Its length is the largest number to return.</param>
    /// <returns>The number of messages written. Zero is success: no message matches.</returns>
    BrokerResult<int> Peek(long fromSequenceNumber, string? sessionId, Span<OutgoingDelivery> destination);

    /// <summary>Receives deferred messages by number: every requested message, or none when it returns an error.</summary>
    /// <remarks>
    /// Called on any thread. Keeps neither span. <see cref="Peek"/> also finds deferred messages, so a caller can read their sizes
    /// before it receives them.
    /// <para>
    /// The error is <see cref="BrokerErrorCode.MessageNotFound"/> when a number is missing, not deferred, locked, in another
    /// session, or occurs twice. A lock belongs to no consumer. When it ends without the message being removed, the message is
    /// deferred again.
    /// </para>
    /// </remarks>
    /// <param name="sequenceNumbers">The numbers to receive. None is <see cref="BrokerErrorCode.InvalidArgument"/>.</param>
    /// <param name="mode">Whether to lock or remove the messages.</param>
    /// <param name="sessionId">
    /// The session of the messages, which a receiver must have locked, or null when the entity does not require sessions. The
    /// locks of the messages end with the lock of the session.
    /// </param>
    /// <param name="destination">
    /// Receives the messages in the order of <paramref name="sequenceNumbers"/>. Must be at least as long, or the call
    /// throws an <see cref="ArgumentOutOfRangeException"/>.
    /// </param>
    /// <returns>The number of messages written, which is the number of <paramref name="sequenceNumbers"/>.</returns>
    BrokerResult<int> ReceiveBySequenceNumber(ReadOnlySpan<long> sequenceNumbers, ReceiveMode mode, string? sessionId, Span<OutgoingDelivery> destination);

    /// <summary>
    /// Removes messages without delivering them, in ascending sequence number. Locked, deferred and scheduled messages stay.
    /// </summary>
    /// <remarks>Called on any thread.</remarks>
    /// <param name="maxCount">The largest number to remove.</param>
    /// <param name="enqueuedBefore">Only messages with an earlier enqueued time. Compared in whole milliseconds.</param>
    /// <param name="sessionId">
    /// Only messages of this session, or null for all. The session does not have to be locked. An entity that does not require
    /// sessions refuses an id as <see cref="BrokerErrorCode.NotAllowed"/>.
    /// </param>
    /// <returns>The number of messages removed.</returns>
    BrokerResult<int> DeleteMessages(int maxCount, DateTimeOffset enqueuedBefore, string? sessionId);
}
