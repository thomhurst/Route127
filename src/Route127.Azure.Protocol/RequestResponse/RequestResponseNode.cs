using System.Buffers;
using Microsoft.Extensions.Logging;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;
using Route127.Azure.Protocol.Management;
using Route127.Buffers;
using Route127.Logging;

namespace Route127.Azure.Protocol.RequestResponse;

/// <summary>What differs between nodes that answer requests.</summary>
/// <param name="StatusCodeName">The application property for the status code.</param>
/// <param name="StatusDescriptionName">The application property for the text of the status.</param>
/// <param name="MaxRequestSize">The largest request in bytes.</param>
internal sealed record RequestResponseOptions(string StatusCodeName, string StatusDescriptionName, uint MaxRequestSize);

/// <summary>
/// Receives requests on one link and answers them on another one of the same AMQP session. "Pairing response links" in
/// docs/architecture.md describes how it finds that link.
/// </summary>
/// <remarks>
/// Thread-safe. One instance can serve the nodes of many entities. Links with different entity paths are never paired.
/// </remarks>
/// <param name="handler">Processes the requests.</param>
/// <param name="options">What differs from other nodes.</param>
/// <param name="waitingResponses">Counts the responses that wait. The same for all nodes of a server.</param>
/// <param name="connectionClock">The clock for the times in error texts. Never the broker clock.</param>
/// <param name="logger">Gets every request that is rejected or fails.</param>
internal sealed partial class RequestResponseNode(
    IRequestHandler handler, RequestResponseOptions options, WaitingResponses waitingResponses, TimeProvider connectionClock, ILogger logger)
{
    /// <summary>The number of requests that a client may send ahead on one link. Our own choice.</summary>
    public const uint RequestCredit = 100;

    // More than the size of a successful response without the names of the status properties, the reply-to, the message id and
    // the value of the body.
    private const int MaxFixedReplyLength = 80;

    // For all links together. 10 is our own choice.
    private readonly LogLimit _rejectedWarnings = new(events: 10);
    private readonly Lock _lock = new();
    private readonly Dictionary<LinkGroupKey, LinkGroup> _groups = [];

    /// <summary>The number of combinations of AMQP session and entity path that have an open link.</summary>
    public int GroupCount
    {
        get
        {
            lock (_lock)
            {
                return _groups.Count;
            }
        }
    }

    /// <summary>Accepts a link in either direction.</summary>
    /// <param name="context">The request of the client.</param>
    /// <param name="entityPath">Names the node. Compared without regard to case.</param>
    /// <param name="observer">Counts the messages that responses deliver, or null.</param>
    /// <param name="maxRequestSize">The largest request in bytes, when the link accepts larger ones than the node usually does.</param>
    public LinkAttachResult Attach(AttachContext context, string entityPath, ILinkObserver? observer = null, long maxRequestSize = 0)
    {
        var group = Join(new LinkGroupKey(context.SessionKey, entityPath));
        if (context.Direction == LinkDirection.Outgoing)
        {
            var responseLink = new ResponseLink(this, group, context, waitingResponses.Get(context.Connection));
            group.Add(responseLink);
            return new LinkAttachResult { Outgoing = responseLink, Observer = observer };
        }

        context.Link.GrantCredit(RequestCredit);
        return new LinkAttachResult
        {
            Incoming = new RequestLink(this, group, context, entityPath),
            MaxMessageSize = (ulong)Math.Max(options.MaxRequestSize, maxRequestSize),
            MaxBlockSize = LinkAttachResult.LargestMaxBlockSize,

            // Requests settle messages and renew locks, which is how a client frees memory. A larger one can only send messages.
            IgnoresMemoryBudget = true,
        };
    }

    /// <summary>Forgets a link that has ended.</summary>
    public void Leave(LinkGroup group, ResponseLink? responseLink)
    {
        if (responseLink is not null)
        {
            group.Remove(responseLink);
        }

        lock (_lock)
        {
            if (--group.LinkCount == 0)
            {
                _groups.Remove(group.Key);
            }
        }
    }

    /// <summary>Handles a message on a request link. Called by the read loop.</summary>
    public void OnRequest(RequestLink link, in IncomingDelivery delivery)
    {
        if (delivery.MessageFormat != 0)
        {
            Reject(link, in delivery, BrokerErrorCode.NotSupported, "The message format of the request is not supported.");
            return;
        }

        AmqpMessageProperties properties;
        NodeRequest request;
        ResponseLink? responseLink;
        LargeRequest? large = null;
        try
        {
            if (delivery.Chunks is { } chunks
                && !LargeRequest.TryRead(chunks, waitingResponses.Budget, ScheduleMessageOperation.MaxMessages, out large))
            {
                Reject(link, in delivery, BrokerErrorCode.MessageSizeExceeded, "The request is too large without the messages in it.");
                return;
            }

            request = Decode(link, in delivery, large, out properties, out responseLink);
        }
        catch (AmqpDecodeException exception)
        {
            // The message of the exception has no values from the client.
            Reject(link, in delivery, BrokerErrorCode.InvalidArgument, $"The request is not valid AMQP. {exception.Message}");
            return;
        }

        if (responseLink is null)
        {
            Reject(link, in delivery, BrokerErrorCode.NotAllowed, "The session has no link for the response to the request.");
            return;
        }

        if (!responseLink.TryReserve())
        {
            Reject(link, in delivery, BrokerErrorCode.ServerBusy, "Too many responses are waiting for the client to receive them.");
            return;
        }

        EncodedResponse message;
        try
        {
            if (!delivery.Settled)
            {
                link.Context.Link.Settle(delivery.DeliveryId, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
            }

            ValueTask<NodeResponse> response;
            try
            {
                response = handler.HandleAsync(in request, responseLink.Ended);
            }
            catch (Exception exception)
            {
                response = ValueTask.FromException<NodeResponse>(exception);
            }

            if (!response.IsCompletedSuccessfully)
            {
                // From here on, the reservation belongs to that method.
                var replyTo = properties.ReplyTo.HasValue ? properties.ReplyTo.Value.ToArray() : null;
                _ = ReplyLaterAsync(link, responseLink, response, properties.MessageId.ToArray(), replyTo);
                return;
            }

            message = CreateMessage(link, response.Result, properties.MessageId, properties.ReplyTo);
        }
        catch
        {
            responseLink.Release();
            throw;
        }

        responseLink.Send(message);
    }

    /// <summary>Decodes a request and finds the link for its response, which is null when there is none.</summary>
    private NodeRequest Decode(
        RequestLink link, scoped in IncomingDelivery delivery, LargeRequest? large, out AmqpMessageProperties properties,
        out ResponseLink? responseLink)
    {
        var payload = large is null ? delivery.Payload : large.Head;

        // The handler reads nested values, so all of them have to be checked first.
        var reader = new AmqpReader(payload);
        while (!reader.AtEnd)
        {
            reader.ReadValidatedValue();
        }

        var layout = SectionScanner.Scan(payload);
        properties = layout.Properties.IsEmpty ? default : AmqpMessageProperties.Decode(layout.Properties.Slice(payload));
        MessageIdText.Validate(properties.MessageId);

        ReadOnlySpan<byte> body = default;
        if (large is not null)
        {
            body = large.Body.Span;
            if (!body.IsEmpty)
            {
                AmqpReader.Validate(body);
            }
        }
        else if (layout.BodyKind == AmqpBodyKind.Value)
        {
            var section = new AmqpReader(layout.Body.Slice(payload));
            section.ReadDescriptor();
            body = section.Remaining;
        }

        responseLink = link.Group.Find(properties.ReplyTo);
        var maxReplySize = responseLink?.MaxMessageSize ?? long.MaxValue;
        return new NodeRequest
        {
            Connection = link.Context.Connection,
            HostName = link.Context.HostName,
            SessionKey = link.Context.SessionKey,
            EntityPath = link.EntityPath,
            MaxReplySize = maxReplySize,
            MaxBodySize = maxReplySize - GetMaxEnvelopeLength(in properties),
            TransactionId = delivery.TransactionId,
            ApplicationProperties = layout.ApplicationProperties.Slice(payload),
            Body = body,
            Large = large,
        };
    }

    /// <summary>Returns a size that is enough for everything in a successful response except the value of its body.</summary>
    private int GetMaxEnvelopeLength(scoped in AmqpMessageProperties request) =>
        MaxFixedReplyLength
        + options.StatusCodeName.Length
        + options.StatusDescriptionName.Length
        + request.MessageId.Length
        + (request.ReplyTo.HasValue ? request.ReplyTo.Value.Length : 0);

    /// <summary>Uses the reservation of the request. Never fails, because nothing observes the task.</summary>
    private async Task ReplyLaterAsync(
        RequestLink link, ResponseLink responseLink, ValueTask<NodeResponse> pending, byte[] messageId, byte[]? replyTo)
    {
        var isReserved = true;
        try
        {
            NodeResponse response;
            try
            {
                response = await pending.ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (responseLink.Ended.IsCancellationRequested)
            {
                responseLink.Release();
                return;
            }
            catch (Exception exception)
            {
                response = Fail(link, exception);
            }

            var message = CreateMessage(link, in response, messageId, replyTo is null ? default : new AmqpOptionalBytes(replyTo));
            isReserved = false;
            responseLink.Send(message);
        }
        catch (Exception exception)
        {
            if (isReserved)
            {
                responseLink.Release();
            }

            // No response was sent, so there is no tracking id.
            TryLogFailed(link, exception, trackingId: null);
        }
    }

    /// <summary>Encodes a response, or status 500 when the handler's writers fail.</summary>
    private EncodedResponse CreateMessage(
        RequestLink link, in NodeResponse response, ReadOnlySpan<byte> messageId, AmqpOptionalBytes replyTo)
    {
        try
        {
            return Encode(in response, messageId, replyTo);
        }
        catch (Exception exception)
        {
            return Encode(Fail(link, exception), messageId, replyTo);
        }
    }

    private EncodedResponse Encode(in NodeResponse response, ReadOnlySpan<byte> messageId, AmqpOptionalBytes replyTo)
    {
        var output = new ArrayBufferWriter<byte>();
        scoped var writer = new AmqpWriter(output);
        try
        {
            new AmqpMessageProperties { To = replyTo, CorrelationId = messageId }.WriteTo(ref writer);

            writer.WriteDescriptor(AmqpDescriptor.ApplicationProperties);
            var map = writer.BeginMap();
            writer.WriteString(options.StatusCodeName);

            // Must be an int. .NET casts it, and Go refuses every other type.
            writer.WriteInt32(response.StatusCode);
            writer.WriteString(options.StatusDescriptionName);
            writer.WriteString(response.StatusDescription);
            var further = response.WriteProperties?.Invoke(ref writer) ?? 0;
            writer.EndMap(map, 2 + further);

            writer.WriteDescriptor(AmqpDescriptor.AmqpValue);
            if (response.WriteBody is { } writeBody)
            {
                writeBody(ref writer);
            }
            else
            {
                writer.WriteNull();
            }

            writer.Flush();
            return writer.External is { Count: > 0 } external
                ? Join(output.WrittenMemory, external, response.DeliveredMessages)
                : new EncodedResponse(output.WrittenMemory, response.DeliveredMessages);
        }
        finally
        {
            writer.Dispose();
        }
    }

    /// <summary>Puts the chunks of large messages between the parts of a response that were written.</summary>
    private static EncodedResponse Join(ReadOnlyMemory<byte> written, IReadOnlyList<ExternalContent> external, int deliveredMessages)
    {
        ContentSegment? first = null;
        ContentSegment? last = null;
        for (var i = 0; i < external.Count; i++)
        {
            foreach (var chunk in external[i].Content)
            {
                Append(chunk);
            }

            var end = i + 1 < external.Count ? (int)external[i + 1].Position : written.Length;
            Append(written[(int)external[i].Position..end]);
        }

        var length = last is null ? 0 : checked((int)last.RunningIndex + last.Memory.Length);
        return new EncodedResponse(written[..(int)external[0].Position], deliveredMessages, first, length);

        void Append(ReadOnlyMemory<byte> memory)
        {
            if (!memory.IsEmpty)
            {
                last = new ContentSegment(memory, last);
                first ??= last;
            }
        }
    }

    private LinkGroup Join(LinkGroupKey key)
    {
        lock (_lock)
        {
            if (!_groups.TryGetValue(key, out var group))
            {
                group = new LinkGroup(key);
                _groups.Add(key, group);
            }

            group.LinkCount++;
            return group;
        }
    }

    private NodeResponse Fail(RequestLink link, Exception exception)
    {
        var error = Map(BrokerErrorCode.InternalError);
        TryLogFailed(link, exception, error.TrackingId);
        return new NodeResponse(error.StatusCode, error.Error.Description ?? "")
        {
            WriteProperties = (ref writer) => ManagementErrorProperties.WriteCondition(ref writer, error.Error.Condition),
        };
    }

    private void TryLogFailed(RequestLink link, Exception exception, Guid? trackingId)
    {
        try
        {
            LogFailed(logger, exception, link.Context.Connection.ConnectionId, link.EntityPath, trackingId);
        }
        catch (Exception)
        {
            // The logger belongs to the host application. If it is broken, the client must still get its response.
        }
    }

    private MappedError Map(BrokerErrorCode code, string? detail = null) =>
        ErrorMapper.Map(new BrokerError(code, detail), default, connectionClock.GetUtcNow());

    private void Reject(RequestLink link, in IncomingDelivery delivery, BrokerErrorCode code, string detail)
    {
        var error = Map(code, detail).Error;
        if (_rejectedWarnings.TryTake(connectionClock, out var unlogged))
        {
            LogRejected(logger, link.Context.Connection.ConnectionId, link.EntityPath, error.Condition, error.Description, unlogged);
        }
        else
        {
            LogRejectedAgain(logger, link.Context.Connection.ConnectionId, link.EntityPath, error.Condition, error.Description);
        }

        if (!delivery.Settled)
        {
            link.Context.Link.Settle(
                delivery.DeliveryId,
                new DeliveryOutcome { Kind = OutcomeKind.Rejected, Error = error });
        }
    }

    [LoggerMessage(EventId = 1, Level = LogLevel.Warning, Message = "Connection {ConnectionId}: rejected a request to {EntityPath} with {Condition}: {Description} Such warnings left out since the last one, at most 10 a minute: {UnloggedWarnings}.")]
    private static partial void LogRejected(
        ILogger logger, string connectionId, LogText entityPath, string condition, string? description, long unloggedWarnings);

    [LoggerMessage(EventId = 17, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: rejected a request to {EntityPath} with {Condition}: {Description}")]
    private static partial void LogRejectedAgain(
        ILogger logger, string connectionId, LogText entityPath, string condition, string? description);

    [LoggerMessage(EventId = 2, Level = LogLevel.Error, Message = "Connection {ConnectionId}: a request to {EntityPath} failed. TrackingId:{TrackingId}")]
    private static partial void LogFailed(ILogger logger, Exception exception, string connectionId, LogText entityPath, Guid? trackingId);
}
