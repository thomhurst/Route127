using System.Buffers;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Management;

/// <summary>Returns messages without locking or changing them.</summary>
/// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-browsing</remarks>
internal sealed class PeekMessageOperation : IManagementOperation
{
    /// <summary>
    /// The size in bytes at which a reply ends, unless its first message alone is larger. Our own choice. The limit of the client
    /// counts when it is lower.
    /// </summary>
    internal const int MaxReplySize = 1024 * 1024;

    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas
    private const int MaxMessages = 250;

    // The map and the list around the entries grow by this when their sizes need four bytes.
    private const int MaxContainerGrowth = 2 * 6;

    /// <inheritdoc/>
    public string Name => "com.microsoft:peek-message";

    /// <inheritdoc/>
    public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct) => new(Peek(in request));

    private static ManagementResult Peek(scoped in ManagementRequest request)
    {
        var body = request.Body;
        if (!body.TryReadRequiredInteger("from-sequence-number"u8, out var from, out var error)
            || !body.TryReadRequiredInteger("message-count"u8, out var requested, out error)
            || !body.TryReadText("session-id"u8, out var sessionId, out error)
            || !body.TryReadBoolean("omit-message-body"u8, out var omitBody, out error))
        {
            return error;
        }

        if (requested < 1)
        {
            return new BrokerError(BrokerErrorCode.ArgumentOutOfRange, "The value of 'message-count' must be at least 1.");
        }

        var count = (int)Math.Min(requested, MaxMessages);
        var buffer = ArrayPool<OutgoingDelivery>.Shared.Rent(count);
        try
        {
            var result = request.Entity.Peek(from, sessionId, buffer.AsSpan(0, count));
            if (!result.IsSuccess)
            {
                return result.Error;
            }

            if (result.Value == 0)
            {
                return ManagementResult.NothingFound;
            }

            // The messages are immutable, so they can be encoded later, without the entity lock.
            var messages = buffer.AsSpan(0, result.Value).ToArray();
            var maxReplySize = Math.Min(MaxReplySize, request.MaxReplySize);
            return ManagementResult.Ok((ref writer) => WriteMessages(ref writer, messages, omitBody, maxReplySize));
        }
        finally
        {
            ArrayPool<OutgoingDelivery>.Shared.Return(buffer, clearArray: true);
        }
    }

    /// <summary>Writes as many messages as fit, and at least one. Clients continue behind the last one.</summary>
    private static void WriteMessages(ref AmqpWriter writer, OutgoingDelivery[] messages, bool omitBody, long maxReplySize)
    {
        Span<byte> prefixBuffer = stackalloc byte[MessageEntryWriter.PrefixBufferSize];
        var map = writer.BeginMap();
        writer.WriteString("messages"u8);
        var list = writer.BeginList();
        var count = 0;
        while (count < messages.Length
            && MessageEntryWriter.TryWrite(
                ref writer, in messages[count], omitBody, count == 0 ? long.MaxValue : maxReplySize - MaxContainerGrowth, prefixBuffer))
        {
            count++;
        }

        writer.EndList(list, count);
        writer.EndMap(map, 1);
    }
}
