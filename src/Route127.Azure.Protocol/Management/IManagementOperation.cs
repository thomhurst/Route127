using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.RequestResponse;

namespace Route127.Azure.Protocol.Management;

/// <summary>One operation of the <c>$management</c> nodes. <see cref="ManagementOperations"/> lists them.</summary>
/// <remarks>Thread-safe. Requests of different links overlap.</remarks>
internal interface IManagementOperation
{
    /// <summary>The value of <c>operation</c> in a request, for example <c>com.microsoft:renew-lock</c>. Constant.</summary>
    string Name { get; }

    /// <summary>
    /// Whether the operation takes part in the transaction of its request. Any other operation runs at once. Constant.
    /// </summary>
    bool IsTransactional => false;

    /// <summary>Runs the operation.</summary>
    /// <remarks>
    /// Called by the read loop of the connection, so it must not block. The bytes of the request are valid only until the
    /// method returns. The compiler enforces that: an <c>async</c> method cannot have this parameter. An operation that waits
    /// reads its values first, and passes them to an <c>async</c> method of its own.
    /// </remarks>
    /// <param name="request">The request.</param>
    /// <param name="ct">Cancelled when the link for the reply ends.</param>
    ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct);
}

/// <summary>A request for an entity that exists.</summary>
internal readonly ref struct ManagementRequest
{
    /// <summary>The connection that sent the request.</summary>
    public required ConnectionInfo Connection { get; init; }

    /// <summary>The entity that the request is for.</summary>
    public required IMessageEntity Entity { get; init; }

    /// <summary>The transaction, or null. Set only for an operation with <see cref="IManagementOperation.IsTransactional"/>.</summary>
    public IBrokerTransaction? Transaction { get; init; }

    /// <summary>Counts the messages of the entity, or null.</summary>
    public EntityMetrics? Metrics { get; init; }

    /// <summary>The values in the body.</summary>
    public ManagementBody Body { get; init; }

    /// <inheritdoc cref="NodeRequest.Large"/>
    public LargeRequest? Large { get; init; }

    /// <summary>
    /// The largest reply in bytes that the client accepts, or <see cref="long.MaxValue"/> when it set no limit. An operation whose
    /// reply can have several entries must respect it.
    /// </summary>
    public required long MaxReplySize { get; init; }

    /// <summary>The size in bytes that the map in the body can have in a reply of <see cref="MaxReplySize"/>. Can be negative.</summary>
    public required long MaxBodySize { get; init; }

    /// <summary>How long the client waits for the reply, or null when it did not say.</summary>
    public TimeSpan? Timeout { get; init; }

    /// <summary>
    /// The UTF-8 name of the client's link that the request is about, or empty. The link need not exist, because clients also
    /// settle after they have lost it.
    /// </summary>
    public ReadOnlySpan<byte> AssociatedLinkName { get; init; }

    /// <summary>Whether the request names a link. This tells an empty name from none.</summary>
    public bool HasAssociatedLinkName { get; init; }
}

/// <summary>What an operation answers. The default value is a success without content.</summary>
internal readonly record struct ManagementResult
{
    /// <summary>A success that found nothing, which is status 204.</summary>
    public static ManagementResult NothingFound => new() { IsNothingFound = true };

    /// <summary>The reason of a failure. The other properties are then ignored.</summary>
    public BrokerError Error { get; private init; }

    /// <summary>The path that the text of the error names, or null for the entity of the request.</summary>
    public string? ErrorPath { get; private init; }

    /// <summary>Whether the operation succeeded but found nothing.</summary>
    public bool IsNothingFound { get; private init; }

    /// <summary>The error condition that a reply with status 204 has all the same, or null.</summary>
    public string? NothingFoundCondition { get; private init; }

    /// <summary>Writes the map in the body, or null for an empty one.</summary>
    public ResponseBodyWriter? WriteBody { get; private init; }

    /// <summary>How many messages the body delivers to the client.</summary>
    public int DeliveredMessages { get; private init; }

    /// <summary>Creates a success that found nothing, with an error condition that says what is missing.</summary>
    public static ManagementResult NothingFoundWith(string condition) => new() { IsNothingFound = true, NothingFoundCondition = condition };

    /// <summary>Creates a success with content. The writer must write a map. Peeked messages are not delivered.</summary>
    public static ManagementResult Ok(ResponseBodyWriter writeBody, int deliveredMessages = 0) =>
        new() { WriteBody = writeBody, DeliveredMessages = deliveredMessages };

    /// <summary>Creates a failure that is about something inside the entity of the request, such as a rule.</summary>
    public static ManagementResult Failed(BrokerError error, string path) => new() { Error = error, ErrorPath = path };

    /// <summary>Uses the result of the broker. Without an error, it is a success without content.</summary>
    public static implicit operator ManagementResult(BrokerError error) => new() { Error = error };
}
