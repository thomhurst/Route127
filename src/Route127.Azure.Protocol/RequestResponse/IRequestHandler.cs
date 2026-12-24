using Route127.Amqp;
using Route127.Amqp.Server;

namespace Route127.Azure.Protocol.RequestResponse;

/// <summary>Processes the requests of a <see cref="RequestResponseNode"/>.</summary>
/// <remarks>Thread-safe. Requests of different connections, and slow requests of one connection, overlap.</remarks>
internal interface IRequestHandler
{
    /// <summary>Processes one request.</summary>
    /// <remarks>
    /// Called by the read loop of the connection, so it must not block. It can complete later, on any thread. An exception
    /// gives the client status 500, and its message is logged, so it must not contain secrets.
    /// </remarks>
    /// <param name="request">The request. Valid only until the method returns, so copy what is needed later.</param>
    /// <param name="ct">Cancelled when the link for the response ends, also because the connection ended.</param>
    ValueTask<NodeResponse> HandleAsync(scoped in NodeRequest request, CancellationToken ct);
}

/// <summary>A decoded request. All its encoded values are valid AMQP.</summary>
internal readonly ref struct NodeRequest
{
    /// <summary>The connection that sent the request.</summary>
    public required ConnectionInfo Connection { get; init; }

    /// <summary>The host name that the client sent, or null. Only for the texts of errors.</summary>
    public string? HostName { get; init; }

    /// <summary>Identifies the AMQP session. Compare it by reference.</summary>
    public required object SessionKey { get; init; }

    /// <summary>The path that the node passed to <see cref="RequestResponseNode.Attach"/>.</summary>
    public required string EntityPath { get; init; }

    /// <summary>
    /// The largest response in bytes that the client accepts, or <see cref="long.MaxValue"/> when it set no limit. The node does
    /// not enforce it, because only the handler knows what it can leave out or refuse.
    /// </summary>
    public required long MaxReplySize { get; init; }

    /// <summary>
    /// The size in bytes that the value of the body can have in a response of <see cref="MaxReplySize"/>, if the status text is
    /// "OK" and there are no further application properties. Negative when not even the rest fits.
    /// </summary>
    public required long MaxBodySize { get; init; }

    /// <summary>The transaction that the request belongs to, or empty.</summary>
    public ReadOnlySpan<byte> TransactionId { get; init; }

    /// <summary>The section with the application properties, or empty. <see cref="AmqpMapReader"/> reads it.</summary>
    public ReadOnlySpan<byte> ApplicationProperties { get; init; }

    /// <summary>The encoded value of an <c>amqp-value</c> body. Empty when the message has no body or another kind.</summary>
    public ReadOnlySpan<byte> Body { get; init; }

    /// <summary>The messages in a request that is larger than a block, which <see cref="Body"/> does not have. Otherwise null.</summary>
    public LargeRequest? Large { get; init; }
}

/// <summary>Writes a value into a response.</summary>
internal delegate void ResponseBodyWriter(ref AmqpWriter writer);

/// <summary>Writes further application properties, each a string and a value, and returns how many it wrote.</summary>
internal delegate int ResponsePropertyWriter(ref AmqpWriter writer);

/// <summary>The answer to a request.</summary>
/// <param name="StatusCode">An HTTP status code.</param>
/// <param name="StatusDescription">Text for people.</param>
internal readonly record struct NodeResponse(int StatusCode, string StatusDescription)
{
    /// <summary>Writes the application properties after the status, or null when there are none.</summary>
    public ResponsePropertyWriter? WriteProperties { get; init; }

    /// <summary>Writes the value of the body, or null for a null body.</summary>
    public ResponseBodyWriter? WriteBody { get; init; }

    /// <summary>How many messages the body delivers to the client. They count as delivered when the response is sent.</summary>
    public int DeliveredMessages { get; init; }
}
