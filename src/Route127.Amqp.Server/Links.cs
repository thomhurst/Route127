namespace Route127.Amqp.Server;

/// <summary>The direction in which messages move on a link, seen from the server.</summary>
public enum LinkDirection : byte
{
    /// <summary>The client sends and the server receives.</summary>
    Incoming,

    /// <summary>The server sends and the client receives.</summary>
    Outgoing,
}

/// <summary>How the sending end settles deliveries. The values are those of the AMQP specification.</summary>
public enum SenderSettleMode : byte
{
    /// <summary>Every delivery is sent unsettled.</summary>
    Unsettled = 0,

    /// <summary>Every delivery is sent settled.</summary>
    Settled = 1,

    /// <summary>Each delivery says whether it is settled.</summary>
    Mixed = 2,
}

/// <summary>How the receiving end settles deliveries. The values are those of the AMQP specification.</summary>
public enum ReceiverSettleMode : byte
{
    /// <summary>The receiver settles without waiting for the sender.</summary>
    First = 0,

    /// <summary>The receiver settles after the sender has settled.</summary>
    Second = 1,
}

/// <summary>An AMQP error.</summary>
/// <param name="Condition">The symbolic error condition, for example <c>amqp:not-found</c>.</param>
/// <param name="Description">Text for people, or null.</param>
public readonly record struct AmqpErrorInfo(string Condition, string? Description);

/// <summary>A client's request to open a link. Immutable, so any thread can read it.</summary>
public sealed class AttachContext
{
    /// <summary>The connection of the link.</summary>
    public required ConnectionInfo Connection { get; init; }

    /// <summary>The same object for every link of one AMQP session. Compare it by reference.</summary>
    public required object SessionKey { get; init; }

    /// <summary>
    /// The engine's side of the link. The endpoint may already grant credit before it returns its result. The reply to
    /// the attach is sent first. Only messages that the client sends before that reply are answered at once, as released.
    /// </summary>
    public required IAmqpLink Link { get; init; }

    /// <summary>
    /// The host name from the client's <c>open</c>. Null when the client sent none, or one that is too long for a host.
    /// </summary>
    public string? HostName { get; init; }

    /// <summary>The name that the client gave the link.</summary>
    public required string Name { get; init; }

    /// <summary>The direction of the link, seen from the server.</summary>
    public required LinkDirection Direction { get; init; }

    /// <summary>The address of the server's end. Null for a transaction coordinator.</summary>
    public string? Address { get; init; }

    /// <summary>
    /// The address of the client's end. On a response link this is the address that requests repeat in <c>reply-to</c>.
    /// </summary>
    public string? PeerAddress { get; init; }

    /// <summary>Whether the client asks for the transaction coordinator instead of an address.</summary>
    public bool IsCoordinator { get; init; }

    /// <summary>The sender settle mode that the client asked for.</summary>
    public SenderSettleMode SenderSettleMode { get; init; } = SenderSettleMode.Mixed;

    /// <summary>The receiver settle mode that the client asked for.</summary>
    public ReceiverSettleMode ReceiverSettleMode { get; init; }

    /// <summary>
    /// The largest message in bytes that the client accepts on the link, or null when it set no limit. Never zero. The engine
    /// does not enforce it.
    /// </summary>
    public ulong? MaxMessageSize { get; init; }

    /// <summary>
    /// The filter of the source as an encoded AMQP map, or empty when absent. It stays encoded because some clients need
    /// it back in the form in which they sent it. The memory stays valid.
    /// </summary>
    public ReadOnlyMemory<byte> EncodedFilter { get; init; }

    /// <summary>The link properties as an encoded AMQP map, or empty when absent. The memory stays valid.</summary>
    public ReadOnlyMemory<byte> EncodedProperties { get; init; }
}

/// <summary>The answer to an <see cref="AttachContext"/>. Immutable, so any thread can read it.</summary>
public sealed class LinkAttachResult
{
    /// <summary>The value of <see cref="MaxBlockSize"/> when it is not set.</summary>
    public const int DefaultMaxBlockSize = 1024 * 1024;

    /// <summary>
    /// The lowest value of <see cref="MaxBlockSize"/>, which is the size of the largest frame. A message in one frame therefore always
    /// arrives in one block.
    /// </summary>
    public const int SmallestMaxBlockSize = AmqpConnection.MaxFrameSize;

    /// <summary>The highest value of <see cref="MaxBlockSize"/>. Every connection has room for one such message.</summary>
    public const int LargestMaxBlockSize = 2 * 1024 * 1024;

    /// <summary>When set, the link is refused with this error and every other property is ignored.</summary>
    public AmqpErrorInfo? Refusal { get; init; }

    /// <summary>The endpoint of an accepted <see cref="LinkDirection.Incoming"/> link.</summary>
    public IIncomingLink? Incoming { get; init; }

    /// <summary>The endpoint of an accepted <see cref="LinkDirection.Outgoing"/> link.</summary>
    public IOutgoingLink? Outgoing { get; init; }

    /// <summary>
    /// The largest message in bytes that an incoming link accepts, from 1 to <see cref="int.MaxValue"/>. Not used for an
    /// outgoing link.
    /// </summary>
    public ulong MaxMessageSize { get; init; }

    /// <summary>
    /// The largest message in bytes that an incoming link gets in one block. A larger one, if <see cref="MaxMessageSize"/> allows it,
    /// comes in <see cref="IncomingDelivery.Chunks"/>. From <see cref="SmallestMaxBlockSize"/> to <see cref="LargestMaxBlockSize"/>.
    /// </summary>
    public int MaxBlockSize { get; init; } = DefaultMaxBlockSize;

    /// <summary>
    /// Whether an incoming link accepts messages also when the <see cref="IMemoryBudget"/> is used. For requests with which a
    /// client frees memory. They count, and the limit of the connection applies to them. Not for one that comes in chunks.
    /// </summary>
    public bool IgnoresMemoryBudget { get; init; }

    /// <summary>Counts the messages of the link, or null when nobody does.</summary>
    public ILinkObserver? Observer { get; init; }

    /// <summary>The filter to return to the client as an encoded AMQP map, or empty for none.</summary>
    public ReadOnlyMemory<byte> EncodedFilter { get; init; }

    /// <summary>The link properties to return to the client as an encoded AMQP map, or empty for none.</summary>
    public ReadOnlyMemory<byte> EncodedProperties { get; init; }
}

/// <summary>Why the engine refuses a message without passing it to <see cref="IIncomingLink.OnMessage"/>.</summary>
public enum MessageRefusal : byte
{
    /// <summary>It is larger than the link accepts, or than the whole <see cref="IMemoryBudget"/>.</summary>
    TooLarge,

    /// <summary>It passed a <see cref="MemoryLimit"/> while it arrived.</summary>
    Memory,
}

/// <summary>Learns what only the engine knows about the messages of a link. Implemented by the protocol layer.</summary>
/// <remarks>Thread-safe, because calls can overlap. The engine holds no lock during a call. Calls must not block.</remarks>
public interface ILinkObserver
{
    /// <summary>Whether to count deliveries. The writer reads it for each delivery, so it must be cheap.</summary>
    bool CountsDeliveries { get; }

    /// <summary>Tells how many deliveries the next flush starts to send to the client.</summary>
    /// <remarks>
    /// Called by the connection writer, at most once per flush and just before it, so the client cannot have them yet. It can come
    /// after the end of the link.
    /// </remarks>
    void OnDelivered(int count);

    /// <summary>Tells that the engine refused a message. Called by the read loop, before the client gets the answer.</summary>
    void OnRefused(MessageRefusal reason);
}

/// <summary>Decides what a new link connects to. Implemented by the protocol layer and called by the engine.</summary>
/// <remarks>Thread-safe. Calls for different links, also of one connection, can overlap.</remarks>
public interface ILinkEndpointResolver
{
    /// <summary>Accepts or refuses a link.</summary>
    /// <remarks>
    /// Called by the read loop of the connection, in the order in which the requests arrived, so it must not block. It may wait asynchronously, for example for the
    /// next available session, and the engine processes other frames meanwhile. It can complete on any thread. A refusal
    /// is a result, not an exception. When the link has ended before an endpoint is returned, the engine calls
    /// <c>OnDetached</c> on that endpoint so that it releases what it holds.
    /// </remarks>
    /// <param name="context">The request of the client.</param>
    /// <param name="ct">Cancelled when the link, its AMQP session or its connection ends.</param>
    ValueTask<LinkAttachResult> AttachAsync(AttachContext context, CancellationToken ct);

    /// <summary>
    /// Tells that a client has settled a delivery in a transaction, but that no endpoint got the outcome, because the link had
    /// ended. The transaction must not commit then: the client would believe that the delivery is settled.
    /// </summary>
    /// <remarks>
    /// Called by the read loop, before it processes the next frame, so it must not block. The engine holds no lock. Does nothing by
    /// default, for a resolver without transactions.
    /// </remarks>
    /// <param name="connection">The connection of the client.</param>
    /// <param name="transactionId">What the client sent as the id. It can be unknown. Valid only during the call.</param>
    void OnSettlementLost(ConnectionInfo connection, ReadOnlySpan<byte> transactionId)
    {
    }
}

/// <summary>The engine's side of one link. Implemented by the engine and called by the protocol layer.</summary>
/// <remarks>
/// Every member is thread-safe and non-blocking, and may be called while an entity lock is held. The only lock that an
/// implementation takes is that of the connection outbox, which is last in the lock order. It never logs or calls back
/// into the caller or the broker. After the link has ended, calls do nothing.
/// <para>
/// No member throws when there is no memory, because the caller can be in the middle of a change to an entity. The link then ends
/// together with its AMQP session, and <c>OnDetached</c> follows on the read loop. <see cref="TrySend"/> returns false in that case.
/// </para>
/// </remarks>
public interface IAmqpLink
{
    /// <summary>
    /// Queues a delivery. Returns false, without any effect, when the link has no credit, the AMQP session window is
    /// closed, the outbox is full, the client has too many unsettled deliveries or the link has ended.
    /// </summary>
    /// <remarks>
    /// Called on any thread, normally under the lock of the entity that delivers. Copies the tag and
    /// <see cref="LinkTransfer.Prefix"/> before it returns, and refers to <see cref="LinkTransfer.Payload"/> until it has
    /// been written.
    /// </remarks>
    bool TrySend(in LinkTransfer transfer);

    /// <summary>
    /// Settles a delivery and tells the client the outcome. On an incoming link this answers
    /// <see cref="IIncomingLink.OnMessage"/>, and on an outgoing link <see cref="IOutgoingLink.OnDisposition"/>. Does nothing
    /// for a delivery that is already settled.
    /// </summary>
    /// <remarks>Called on any thread, also during those calls. Copies the spans.</remarks>
    void Settle(uint deliveryId, in DeliveryOutcome outcome);

    /// <summary>
    /// Adds to the credit of an incoming link. Call it once, when the link opens. The engine then tops the link up to that
    /// amount on its own.
    /// </summary>
    /// <remarks>Called on any thread.</remarks>
    void GrantCredit(uint credit);

    /// <summary>
    /// Answers a drain request of the client, after the deliveries that are already queued. Unused credit is given up.
    /// </summary>
    /// <remarks>Called on any thread, normally under the lock of the entity that delivers.</remarks>
    void CompleteDrain();

    /// <summary>Ends the link, after the deliveries that are already queued.</summary>
    /// <remarks>Called on any thread. <c>OnDetached</c> follows on the read loop of the connection.</remarks>
    /// <param name="error">The reason, or null for a normal end.</param>
    void Detach(AmqpErrorInfo? error);
}

/// <summary>Receives what a client sends on a link. Implemented by the protocol layer and called by the engine.</summary>
/// <remarks>
/// One read loop makes all calls to the links of a connection, so they never overlap for one connection. They must not
/// block, because that stops every link of the connection. The engine holds no lock during a call.
/// </remarks>
public interface IIncomingLink
{
    /// <summary>Handles a complete message.</summary>
    /// <remarks>
    /// Called by the read loop. The spans of <paramref name="delivery"/> are valid only during the call, so copy what is
    /// needed later. Unless the delivery is settled, answer it with <see cref="IAmqpLink.Settle"/>, now or later.
    /// </remarks>
    void OnMessage(in IncomingDelivery delivery);

    /// <summary>Releases everything that the link holds. Called exactly once by the read loop, whatever ended the link.</summary>
    void OnDetached();
}

/// <summary>Receives a client's answers on a link that the server sends on. Implemented by the protocol layer.</summary>
/// <remarks>
/// One read loop makes all calls to the links of a connection, so they never overlap for one connection. They must not
/// block, because that stops every link of the connection. The engine holds no lock during a call.
/// </remarks>
public interface IOutgoingLink
{
    /// <summary>Tells the current credit.</summary>
    /// <remarks>Called by the read loop. May call the broker, which may deliver before the call returns.</remarks>
    /// <param name="credit">
    /// The number of deliveries that the client can accept now. Replaces the earlier value. A delivery on another thread can use
    /// it before this call, so only the result of <see cref="IAmqpLink.TrySend"/> is certain.
    /// </param>
    /// <param name="drain">
    /// When true, send what is available and then call <see cref="IAmqpLink.CompleteDrain"/>, also when the credit is zero.
    /// </param>
    void OnFlow(uint credit, bool drain);

    /// <summary>Handles the client's outcome for one delivery.</summary>
    /// <remarks>
    /// Called by the read loop, once per delivery. When the client sends another outcome later, the first one counts. The
    /// spans are valid only during the call. Answer with <see cref="IAmqpLink.Settle"/>, now or later, because most clients
    /// wait for it.
    /// </remarks>
    void OnDisposition(uint deliveryId, ReadOnlySpan<byte> deliveryTag, in DeliveryOutcome outcome);

    /// <summary>Tells that <see cref="IAmqpLink.TrySend"/> can succeed again after it returned false.</summary>
    /// <remarks>Called by the read loop, without a lock. May call the broker.</remarks>
    void OnWritable();

    /// <summary>Releases everything that the link holds. Called exactly once by the read loop, whatever ended the link.</summary>
    void OnDetached();
}
