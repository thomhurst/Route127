using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Logging;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;
using Route127.Azure.Protocol.Management;
using Route127.Azure.Protocol.RequestResponse;
using Route127.Logging;

namespace Route127.Azure.Protocol.Cbs;

/// <summary>The node <c>$cbs</c>, to which clients send their tokens (claims-based security).</summary>
/// <remarks>
/// It accepts every token for an entity that exists, and gives no protection. It never logs a token, and keeps only its audience
/// and expiry time.
/// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-amqp-protocol-guide
/// </remarks>
internal sealed partial class CbsNode : ILinkNode, IRequestHandler
{
    private const string Address = "$cbs";
    private const int Accepted = 202;

    // Our own choice. A token is much smaller, also a JWT with many claims.
    private const uint MaxRequestSize = 64 * 1024;

    // Longer than any address of an entity, and still small when a connection has the largest number of audiences.
    private const int MaxAudienceLength = 1024;

    // The names are those of the SDKs:
    // https://github.com/Azure/azure-amqp/blob/a09e9eb5b166245a9fe11e64cb5f3f0d8657d835/src/Cbs/CbsConstants.cs#L23-L80
    private static readonly RequestResponseOptions Options = new("status-code", "status-description", MaxRequestSize);

    private readonly Func<string, bool> _entityExists;
    private readonly TimeProvider _connectionClock;
    private readonly ILogger _logger;
    private readonly RequestResponseNode _requests;

    // Go closes its links after each token, so the tokens belong to the connection and not to a link. There is one
    // ConnectionInfo for each connection, and OnConnectionEnded removes it.
    private readonly ConcurrentDictionary<ConnectionInfo, ConnectionTokens> _tokens = new(ReferenceEqualityComparer.Instance);
    private readonly Func<ConnectionInfo, ConnectionTokens> _createTokens;

    /// <summary>Creates the node.</summary>
    /// <param name="entityExists">Whether there is an entity with this path.</param>
    /// <param name="waitingResponses">Counts the responses that wait for a client.</param>
    /// <param name="connectionClock">The clock for the expiry of tokens and the times in errors.</param>
    /// <param name="logger">Receives the refused requests.</param>
    public CbsNode(Func<string, bool> entityExists, WaitingResponses waitingResponses, TimeProvider connectionClock, ILogger logger)
    {
        _entityExists = entityExists;
        _connectionClock = connectionClock;
        _logger = logger;
        _createTokens = connection => new ConnectionTokens(connection.ConnectionId, connectionClock, logger);
        _requests = new RequestResponseNode(this, Options, waitingResponses, connectionClock, logger);
    }

    /// <summary>The number of AMQP sessions that have an open link to the node.</summary>
    internal int SessionCount => _requests.GroupCount;

    /// <summary>The number of connections that have sent a token and not ended.</summary>
    internal int ConnectionCount => _tokens.Count;

    /// <inheritdoc/>
    public bool TryAttach(AttachContext context, CancellationToken ct, out ValueTask<LinkAttachResult> result)
    {
        // The address of a transaction coordinator is null, which gives an empty span. .NET and Python can send a whole URI.
        var address = context.Address.AsSpan();
        if (!address[(address.LastIndexOf('/') + 1)..].Equals(Address, StringComparison.OrdinalIgnoreCase))
        {
            result = default;
            return false;
        }

        result = new(_requests.Attach(context, Address));
        return true;
    }

    /// <inheritdoc/>
    public ValueTask<NodeResponse> HandleAsync(scoped in NodeRequest request, CancellationToken ct)
    {
        var response = PutToken(in request, out var repeatsQuery);
        if (response.StatusCode != Accepted)
        {
            LogRefused(
                _logger, request.Connection.ConnectionId, response.StatusCode,
                repeatsQuery ? LogAddress.HiddenText : response.StatusDescription);
        }

        return new(response);
    }

    /// <summary>Returns the tokens of a connection.</summary>
    internal ConnectionTokens GetTokens(ConnectionInfo connection) => _tokens.GetOrAdd(connection, _createTokens);

    /// <summary>Forgets the tokens of a connection. Called after its last link has ended.</summary>
    internal void OnConnectionEnded(ConnectionInfo connection)
    {
        if (_tokens.TryRemove(connection, out var tokens))
        {
            tokens.Dispose();
        }
    }

    /// <summary>Decides whether a token is valid for an audience. Accepts everything: checks can be added here.</summary>
    internal static bool Validate(ReadOnlySpan<byte> token, string audience) => true;

    /// <summary>Carries out a request.</summary>
    /// <param name="request">The request.</param>
    /// <param name="repeatsQuery">Whether the text of the response contains the query of the audience, which must not be logged.</param>
    private NodeResponse PutToken(scoped in NodeRequest request, out bool repeatsQuery)
    {
        repeatsQuery = false;
        ReadOnlySpan<byte> operation = default;
        ReadOnlySpan<byte> name = default;
        ReadOnlySpan<byte> expiration = default;
        var properties = new AmqpMapReader(request.ApplicationProperties);
        while (properties.MoveNext())
        {
            if (properties.KeyEquals("operation"u8))
            {
                operation = ReadText(properties.Value);
            }
            else if (properties.KeyEquals("name"u8))
            {
                name = ReadText(properties.Value);
            }
            else if (properties.KeyEquals("expiration"u8))
            {
                expiration = properties.Value;
            }
        }

        if (!operation.SequenceEqual("put-token"u8))
        {
            return new NodeResponse(400, operation.IsEmpty
                ? "The request does not name an operation."
                : $"The operation '{ClientText.CleanName(Encoding.UTF8.GetString(operation))}' is not supported.");
        }

        if (!request.TransactionId.IsEmpty)
        {
            return new NodeResponse(400, "The operation 'put-token' cannot be part of a transaction.");
        }

        var token = ReadToken(request.Body);
        if (token.Trim((byte)' ').IsEmpty)
        {
            return new NodeResponse(400, "The token is missing or malformed.");
        }

        var audience = GetAudience(name);
        if (!Validate(token, audience))
        {
            return new NodeResponse(401, "The token is not valid.");
        }

        if (GetMissingEntity(audience) is { } path)
        {
            // The text has the decoded path, so that is the one to check.
            repeatsQuery = new LogAddress(path).HasQuery;
            var error = ErrorMapper.Map(
                new BrokerError(BrokerErrorCode.EntityNotFound),
                new ErrorContext { Host = request.HostName, EntityPath = path },
                _connectionClock.GetUtcNow());
            return new NodeResponse(error.StatusCode, error.Error.Description ?? "");
        }

        if (!GetTokens(request.Connection).TryRecord(audience, ReadExpiry(expiration, token)))
        {
            return new NodeResponse(403, "The maximum number of '1000' tokens per connection has been reached.");
        }

        LogAccepted(_logger, request.Connection.ConnectionId, audience);

        return new NodeResponse(Accepted, "Accepted");
    }

    /// <summary>
    /// Returns the path of the entity that an audience names, when there is no such entity. Returns null for the audience of a
    /// namespace, and for one that is not a URI.
    /// </summary>
    /// <remarks>
    /// The Go SDK reports CodeNotFound only for this answer, and not when the link is refused. Its live tests expect that code:
    /// https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/client_test.go#L151-L220
    /// </remarks>
    private string? GetMissingEntity(string audience)
    {
        if (!audience.Contains("://", StringComparison.Ordinal))
        {
            return null;
        }

        var path = LinkAddress.GetPath(audience);
        if (path.EndsWith(ManagementNode.Suffix, StringComparison.OrdinalIgnoreCase))
        {
            path = path[..^ManagementNode.Suffix.Length];
        }

        return path.Length == 0 || path is ['$', ..] || _entityExists(path) ? null : path;
    }

    private static ReadOnlySpan<byte> ReadToken(ReadOnlySpan<byte> body)
    {
        if (body.IsEmpty)
        {
            return default;
        }

        var reader = new AmqpReader(body);
        return reader.PeekType() == AmqpType.Binary ? reader.ReadBinary() : ReadText(body);
    }

    /// <summary>Returns the text of a string or symbol, or empty for another type.</summary>
    private static ReadOnlySpan<byte> ReadText(ReadOnlySpan<byte> encoded)
    {
        var reader = new AmqpReader(encoded);
        return reader.PeekType() is AmqpType.String or AmqpType.Symbol ? reader.ReadUtf8() : default;
    }

    /// <summary>Returns the audience. A very long one becomes its start and a hash, so that it is still unique.</summary>
    private static string GetAudience(ReadOnlySpan<byte> name)
    {
        var audience = Encoding.UTF8.GetString(name);
        if (audience.Length <= MaxAudienceLength)
        {
            return audience;
        }

        // A URI that is cut before its path can lose the at sign after a password. LogAddress could then not find the password, so
        // only the scheme is kept.
        const string SchemeEnd = "://";
        var start = audience.AsSpan(0, MaxAudienceLength);
        if (start.IndexOf(SchemeEnd, StringComparison.Ordinal) is >= 0 and var schemeEnd)
        {
            var authority = schemeEnd + SchemeEnd.Length;
            if (!start[authority..].Contains('/'))
            {
                start = start[..authority];
            }
        }

        return string.Concat(start, "#", Convert.ToHexString(SHA256.HashData(name)));
    }

    /// <summary>
    /// Returns the expiry time from the request, or else from the token, or else <see cref="DateTime.MaxValue"/>.
    /// </summary>
    /// <remarks>
    /// .NET, Java and Python send a timestamp, Go a string with Unix seconds, and JavaScript nothing. A number counts as
    /// Unix seconds.
    /// https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/internal/cbs.go#L62-L70
    /// </remarks>
    private static DateTime ReadExpiry(ReadOnlySpan<byte> expiration, ReadOnlySpan<byte> token)
    {
        if (!expiration.IsEmpty)
        {
            try
            {
                var reader = new AmqpReader(expiration);
                switch (reader.PeekType())
                {
                    case AmqpType.Timestamp:
                        return AmqpTimestamp.ToDateTime(reader.ReadTimestamp());
                    case AmqpType.String or AmqpType.Symbol:
                        if (SasToken.TryParseSeconds(reader.ReadUtf8(), out var text))
                        {
                            return FromUnixSeconds(text);
                        }

                        break;
                    default:
                        return FromUnixSeconds(reader.ReadWholeNumber());
                }
            }
            catch (AmqpDecodeException)
            {
                // Another type, or a number that is out of range. An unreadable expiry never makes a token invalid.
            }
        }

        return SasToken.TryReadExpiry(token, out var seconds) ? FromUnixSeconds(seconds) : DateTime.MaxValue;
    }

    private static DateTime FromUnixSeconds(long seconds) =>
        AmqpTimestamp.ToDateTime(Math.Clamp(seconds, long.MinValue / 1000, long.MaxValue / 1000) * 1000);

    [LoggerMessage(EventId = 3, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: refused a $cbs request with status {StatusCode}: {Description}")]
    private static partial void LogRefused(ILogger logger, string connectionId, int statusCode, string description);

    [LoggerMessage(EventId = 15, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: accepted a token for {Audience}.")]
    private static partial void LogAccepted(ILogger logger, string connectionId, LogAddress audience);
}
