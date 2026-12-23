using System.Globalization;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Management;

/// <summary>Receives deferred messages by their sequence numbers: all of them, or none.</summary>
/// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-deferral</remarks>
internal sealed class ReceiveBySequenceNumberOperation : IManagementOperation
{
    /// <summary>
    /// The most sequence numbers in one request. Our own choice, because Azure documents no limit. The entity is locked during the
    /// receive, which <c>DeferredReceiveBenchmarks</c> measures for this many numbers.
    /// </summary>
    internal const int MaxSequenceNumbers = 10_000;

    /// <summary>
    /// The largest total size in bytes of the entries in a reply with several messages. Our own choice. A single message is
    /// always returned, because the client has no smaller request. The limit of the client counts when it is lower.
    /// </summary>
    internal const int MaxReplySize = 16 * 1024 * 1024;

    // The start of the map, the key "messages" and the start of the list.
    private const int MaxContainerOverhead = 9 + 10 + 9;

    /// <inheritdoc/>
    public string Name => "com.microsoft:receive-by-sequence-number";

    /// <inheritdoc/>
    public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct) => new(Receive(in request));

    private static ManagementResult Receive(scoped in ManagementRequest request)
    {
        var body = request.Body;
        if (!body.TryReadLongs("sequence-numbers"u8, MaxSequenceNumbers, out var sequenceNumbers, out var error)
            || !TryReadMode(in body, out var mode, out error)
            || !body.TryReadText("session-id"u8, out var sessionId, out error))
        {
            return error;
        }

        error = CheckReplySize(in request, sequenceNumbers, sessionId);
        if (!error.IsSuccess)
        {
            return error;
        }

        // The reply is encoded later, so it needs an array of its own. A receive that succeeds fills it.
        var messages = new OutgoingDelivery[sequenceNumbers.Length];
        var result = request.Entity.ReceiveBySequenceNumber(sequenceNumbers, mode, sessionId, messages);
        if (!result.IsSuccess)
        {
            return result.Error;
        }

        // The messages are immutable, so no entity lock is needed to encode them.
        var count = result.Value;
        return ManagementResult.Ok((ref writer) => WriteMessages(ref writer, messages.AsSpan(0, count)), deliveredMessages: count);
    }

    private static bool TryReadMode(in ManagementBody body, out ReceiveMode mode, out BrokerError error)
    {
        mode = default;
        if (!body.TryReadRequiredInteger("receiver-settle-mode"u8, out var value, out error))
        {
            return false;
        }

        switch (value)
        {
            case 0:
                mode = ReceiveMode.ReceiveAndDelete;
                return true;
            case 1:
                mode = ReceiveMode.PeekLock;
                return true;
            default:
                error = new BrokerError(BrokerErrorCode.ArgumentOutOfRange, "The value of 'receiver-settle-mode' must be 0 or 1.");
                return false;
        }
    }

    /// <summary>
    /// Refuses a request whose reply would be too large. This happens before the receive, because a message that is removed or
    /// locked and then left out of the reply would be lost to the client.
    /// </summary>
    /// <remarks>
    /// The check ends at the first number without a message in the session, because the receive then refuses the whole request. A
    /// message can only grow between this check and the receive when another client changes its properties. The reply then exceeds
    /// the limit by that growth. Each number takes the entity lock for a short time, so other clients can use the entity in between.
    /// </remarks>
    private static BrokerError CheckReplySize(scoped in ManagementRequest request, long[] sequenceNumbers, string? sessionId)
    {
        if (sequenceNumbers.Length == 1)
        {
            return default;
        }

        var maxSize = Math.Min(MaxReplySize, request.MaxBodySize - MaxContainerOverhead);
        var size = 0L;
        var found = default(OutgoingDelivery);
        foreach (var sequenceNumber in sequenceNumbers)
        {
            var result = request.Entity.Peek(sequenceNumber, sessionId, new Span<OutgoingDelivery>(ref found));
            if (!result.IsSuccess)
            {
                return result.Error;
            }

            if (result.Value == 0 || found.SequenceNumber != sequenceNumber)
            {
                return default;
            }

            size += MessageEntryWriter.GetMaxLength(in found);
            if (size > maxSize)
            {
                return new BrokerError(
                    BrokerErrorCode.MessageSizeExceeded,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"The messages do not fit into one reply of at most {Math.Min(MaxReplySize, request.MaxReplySize)} bytes. Ask for fewer sequence numbers."));
            }
        }

        return default;
    }

    private static void WriteMessages(ref AmqpWriter writer, ReadOnlySpan<OutgoingDelivery> messages)
    {
        Span<byte> prefixBuffer = stackalloc byte[MessageEntryWriter.PrefixBufferSize];
        var map = writer.BeginMap();
        writer.WriteString("messages"u8);
        var list = writer.BeginList();
        foreach (ref readonly var message in messages)
        {
            MessageEntryWriter.TryWrite(ref writer, in message, omitBody: false, long.MaxValue, prefixBuffer);
        }

        writer.EndList(list, messages.Length);
        writer.EndMap(map, 1);
    }
}
