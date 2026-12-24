using System.Text;
using Microsoft.Extensions.Logging;
using Route127.Amqp;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;
using Route127.Azure.Protocol.RequestResponse;
using Route127.Azure.Protocol.Transactions;
using Route127.Logging;

namespace Route127.Azure.Protocol.Management;

/// <summary>Answers the requests to the <c>$management</c> nodes of all entities.</summary>
/// <remarks>
/// Expects the path of the entity, without <c>/$management</c>, in <see cref="NodeRequest.EntityPath"/>. The format of requests
/// and replies: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-amqp-request-response
/// </remarks>
internal sealed partial class ManagementRequestHandler : IRequestHandler
{
    // Longer than the name of any operation, so a longer one is unknown.
    private const int MaxOperationNameLength = 128;

    // The key "com.microsoft:tracking-id" and the start of a string.
    private const int MaxTrackingIdOverhead = 28 + 5;

    // The longest time that a .NET timer accepts, about 49.7 days.
    private const long MaxTimeoutMilliseconds = uint.MaxValue - 1;

    private readonly IBroker _broker;
    private readonly TransferGroups _transferGroups;
    private readonly TimeProvider _connectionClock;
    private readonly ILogger _logger;
    private readonly MessageMetrics? _metrics;
    private readonly Dictionary<string, IManagementOperation> _operations;

    /// <summary>Creates a handler for the entities of one broker.</summary>
    /// <param name="broker">The broker.</param>
    /// <param name="transferGroups">Finds the AMQP sessions with transactions across entities.</param>
    /// <param name="connectionClock">The clock for the times in error texts, and for the duration of requests. Never the broker clock.</param>
    /// <param name="logger">Gets every request, with its result.</param>
    /// <param name="operations">The operations, normally those of <see cref="ManagementOperations"/>.</param>
    /// <param name="metrics">Counts the messages of requests, or null.</param>
    public ManagementRequestHandler(
        IBroker broker, TransferGroups transferGroups, TimeProvider connectionClock, ILogger logger,
        ReadOnlySpan<IManagementOperation> operations, MessageMetrics? metrics = null)
    {
        _broker = broker;
        _transferGroups = transferGroups;
        _connectionClock = connectionClock;
        _logger = logger;
        _metrics = metrics;
        _operations = new Dictionary<string, IManagementOperation>(operations.Length, StringComparer.Ordinal);
        foreach (var operation in operations)
        {
            _operations.Add(operation.Name, operation);
        }
    }

    /// <inheritdoc/>
    public ValueTask<NodeResponse> HandleAsync(scoped in NodeRequest request, CancellationToken ct)
    {
        var started = _connectionClock.GetTimestamp();
        ReadOnlySpan<byte> operationName = default;
        ReadOnlySpan<byte> trackingId = default;
        ReadOnlySpan<byte> associatedLinkName = default;
        ReadOnlySpan<byte> timeout = default;
        ReadOnlySpan<byte> shortTimeout = default;
        var properties = new AmqpMapReader(request.ApplicationProperties);
        while (properties.MoveNext())
        {
            if (properties.KeyEquals("operation"u8))
            {
                operationName = ReadText(properties.Value);
            }
            else if (properties.KeyEquals("com.microsoft:tracking-id"u8))
            {
                trackingId = ReadText(properties.Value);
            }
            else if (properties.KeyEquals("associated-link-name"u8))
            {
                associatedLinkName = properties.Value;
            }
            else if (properties.KeyEquals("com.microsoft:server-timeout"u8))
            {
                timeout = properties.Value;
            }
            else if (properties.KeyEquals("server-timeout"u8))
            {
                // Go uses this name.
                shortTimeout = properties.Value;
            }
        }

        var context = new ReplyContext(
            request.Connection.ConnectionId, request.HostName, request.EntityPath, null, trackingId.IsEmpty ? null : trackingId.ToArray(),
            OperationName: null, started);
        if (Find(operationName) is not { } operation)
        {
            return new(Reply(NotSupported(operationName.IsEmpty
                ? "The request does not name an operation."
                : $"The operation '{ClientText.CleanName(Encoding.UTF8.GetString(operationName))}' is not supported."), context));
        }

        context = context with { OperationName = operation.Name };
        // Looked up for each request, because the entity can be deleted, and created again, while the link is open.
        if (!_broker.TryGetEntity(request.EntityPath, out var entity))
        {
            return new(Reply(new BrokerError(BrokerErrorCode.EntityNotFound), context));
        }

        context = context with { EntityKind = entity.Kind };
        if (!TryReadTimeout(timeout.IsEmpty ? shortTimeout : timeout, out var serverTimeout))
        {
            return new(Reply(InvalidArgument("The value of 'server-timeout' is not an integer."), context));
        }

        // Ignoring a name of another type would skip the check of who holds a session.
        var hasAssociatedLinkName = !associatedLinkName.IsEmpty && new AmqpReader(associatedLinkName).PeekType() != AmqpType.Null;
        if (hasAssociatedLinkName && new AmqpReader(associatedLinkName).PeekType() is not (AmqpType.String or AmqpType.Symbol))
        {
            return new(Reply(InvalidArgument("The value of 'associated-link-name' is not a string."), context));
        }

        if (request.Body.IsEmpty || new AmqpReader(request.Body).PeekType() != AmqpType.Map)
        {
            return new(Reply(InvalidArgument("The body of the request is not a map."), context));
        }

        // .NET adds the transaction to every request in the scope of one, so the other operations ignore it.
        // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/ManagementUtilities.cs#L18-L44
        IBrokerTransaction? transaction = null;
        if (!request.TransactionId.IsEmpty && operation.IsTransactional)
        {
            var error = FindTransaction(in request, entity, out transaction);
            if (!error.IsSuccess)
            {
                return new(Reply(error, context));
            }
        }

        var managementRequest = new ManagementRequest
        {
            Connection = request.Connection,
            Entity = entity,
            Transaction = transaction,
            Metrics = _metrics?.Find(entity.Path),
            Body = new ManagementBody(request.Body),
            Large = request.Large,
            MaxReplySize = request.MaxReplySize,
            MaxBodySize = request.MaxBodySize - (trackingId.IsEmpty ? 0 : MaxTrackingIdOverhead + trackingId.Length),
            Timeout = serverTimeout,
            AssociatedLinkName = hasAssociatedLinkName ? ReadText(associatedLinkName) : default,
            HasAssociatedLinkName = hasAssociatedLinkName,
        };

        ValueTask<ManagementResult> result;
        try
        {
            result = operation.ExecuteAsync(in managementRequest, ct);
        }
        catch (Exception exception)
        {
            result = ValueTask.FromException<ManagementResult>(exception);
        }

        return result.IsCompletedSuccessfully ? new(Reply(result.Result, context)) : ReplyLaterAsync(result, context, ct);
    }

    private BrokerError FindTransaction(scoped in NodeRequest request, IMessageEntity entity, out IBrokerTransaction? transaction)
    {
        (var error, transaction) = _broker.Transactions.Find(request.Connection, request.TransactionId);

        // Only messages on a link can go via another entity. Without this check, the request would decide which entity the
        // transaction can use, when it is the first operation.
        return error.IsSuccess && _transferGroups.Find(request.SessionKey) is { } group && group.IsOther(entity)
            ? new BrokerError(
                BrokerErrorCode.NotAllowed,
                $"The transaction uses '{group.ViaPath}', so a request in it cannot be for another queue or topic.")
            : error;
    }

    private async ValueTask<NodeResponse> ReplyLaterAsync(ValueTask<ManagementResult> pending, ReplyContext context, CancellationToken ct)
    {
        ManagementResult result;
        try
        {
            result = await pending.ConfigureAwait(false);
        }
        catch (Exception exception) when (!ct.IsCancellationRequested)
        {
            // Without this, the reply of RequestResponseNode would have no error condition.
            LogFailed(_logger, exception, context.ConnectionId, context.EntityPath);
            result = new BrokerError(BrokerErrorCode.InternalError);
        }

        return Reply(result, context);
    }

    private NodeResponse Reply(in ManagementResult result, in ReplyContext context)
    {
        var trackingId = context.TrackingId;
        if (result.Error.IsSuccess)
        {
            var condition = result.NothingFoundCondition;
            var statusCode = result.IsNothingFound ? 204 : 200;
            if (_logger.IsEnabled(LogLevel.Debug))
            {
                LogAnswered(_logger, context.ConnectionId, context.OperationName, context.EntityPath, statusCode, GetMilliseconds(context));
            }

            return new NodeResponse(statusCode, "OK")
            {
                WriteProperties = condition is not null
                    ? (ref writer) => ManagementErrorProperties.WriteCondition(ref writer, condition) + WriteTrackingId(ref writer, trackingId)
                    : trackingId is null ? null : (ref writer) => WriteTrackingId(ref writer, trackingId),
                WriteBody = result.WriteBody ?? WriteEmptyMap,
                DeliveredMessages = result.DeliveredMessages,
            };
        }

        var error = ErrorMapper.Map(
            result.Error,
            new ErrorContext
            {
                Host = context.HostName, EntityPath = result.ErrorPath ?? context.EntityPath, EntityKind = context.EntityKind,
            },
            _connectionClock.GetUtcNow());
        if (_logger.IsEnabled(LogLevel.Debug))
        {
            LogRefused(
                _logger, context.ConnectionId, context.OperationName, context.EntityPath, error.StatusCode, GetMilliseconds(context),
                error.Error.Condition, error.Error.Description);
        }

        return new NodeResponse(error.StatusCode, error.Error.Description ?? "")
        {
            WriteProperties = (ref writer) =>
                ManagementErrorProperties.WriteCondition(ref writer, error.Error.Condition) + WriteTrackingId(ref writer, trackingId),
            WriteBody = WriteEmptyMap,
        };
    }

    private double GetMilliseconds(in ReplyContext context) => _connectionClock.GetElapsedTime(context.Started).TotalMilliseconds;

    private static int WriteTrackingId(ref AmqpWriter writer, byte[]? trackingId)
    {
        if (trackingId is null)
        {
            return 0;
        }

        writer.WriteString("com.microsoft:tracking-id"u8);
        writer.WriteString(trackingId);
        return 1;
    }

    private static void WriteEmptyMap(ref AmqpWriter writer) => writer.EndMap(writer.BeginMap(), 0);

    /// <summary>Finds an operation without creating a string for its name.</summary>
    private IManagementOperation? Find(ReadOnlySpan<byte> name)
    {
        if (name.Length > MaxOperationNameLength)
        {
            return null;
        }

        // UTF-8 never has fewer bytes than UTF-16 has characters.
        Span<char> buffer = stackalloc char[MaxOperationNameLength];
        var length = Encoding.UTF8.GetChars(name, buffer);
        _operations.GetAlternateLookup<ReadOnlySpan<char>>().TryGetValue(buffer[..length], out var operation);
        return operation;
    }

    /// <summary>Reads the timeout in milliseconds. It is null when the client sent none. Returns false for a wrong type.</summary>
    private static bool TryReadTimeout(ReadOnlySpan<byte> encoded, out TimeSpan? timeout)
    {
        timeout = null;
        if (encoded.IsEmpty || new AmqpReader(encoded).PeekType() == AmqpType.Null)
        {
            return true;
        }

        if (!ManagementBody.TryReadInteger(encoded, out var milliseconds))
        {
            return false;
        }

        timeout = TimeSpan.FromMilliseconds(Math.Clamp(milliseconds, 0, MaxTimeoutMilliseconds));
        return true;
    }

    /// <summary>Returns the text of a string or symbol, or empty for another type.</summary>
    private static ReadOnlySpan<byte> ReadText(ReadOnlySpan<byte> encoded)
    {
        var reader = new AmqpReader(encoded);
        return reader.PeekType() is AmqpType.String or AmqpType.Symbol ? reader.ReadUtf8() : default;
    }

    private static BrokerError NotSupported(string detail) => new(BrokerErrorCode.NotSupported, detail);

    private static BrokerError InvalidArgument(string detail) => new(BrokerErrorCode.InvalidArgument, detail);

    // Without an operation, the description has the name that the client sent.
    [LoggerMessage(EventId = 5, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: refused the management request {Operation} to {EntityPath} with status {StatusCode} after {Milliseconds} ms, with {Condition}: {Description}", SkipEnabledCheck = true)]
    private static partial void LogRefused(
        ILogger logger, string connectionId, string? operation, LogText entityPath, int statusCode, double milliseconds, string condition,
        string? description);

    [LoggerMessage(EventId = 16, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: answered the management request {Operation} to {EntityPath} with status {StatusCode} after {Milliseconds} ms.", SkipEnabledCheck = true)]
    private static partial void LogAnswered(
        ILogger logger, string connectionId, string? operation, LogText entityPath, int statusCode, double milliseconds);

    [LoggerMessage(EventId = 6, Level = LogLevel.Error, Message = "Connection {ConnectionId}: a management request to {EntityPath} failed.")]
    private static partial void LogFailed(ILogger logger, Exception exception, string connectionId, LogText entityPath);

    /// <summary>What a reply needs from its request after the bytes of the request are gone.</summary>
    private readonly record struct ReplyContext(
        string ConnectionId, string? HostName, string EntityPath, EntityKind? EntityKind, byte[]? TrackingId, string? OperationName, long Started);
}
