using System.Buffers;
using System.Globalization;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Management;

/// <summary>Receives deferred messages by their sequence numbers: all of them, or none.</summary>
/// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-deferral</remarks>
internal sealed class ReceiveBySequenceNumberOperation : IManagementOperation
{
    /// <summary>The most sequence numbers in one request. Our own choice, because Azure documents no limit.</summary>
    internal const int MaxSequenceNumbers = 10_000;

    /// <summary>
    /// The largest total size in bytes of the entries in a reply with several messages. Our own choice. A single message is
    /// always returned, because the client has no smaller request.
    /// </summary>
    internal const int MaxReplySize = 16 * 1024 * 1024;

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

        error = CheckReplySize(request.Entity, sequenceNumbers);
        if (!error.IsSuccess)
        {
            return error;
        }

        var buffer = ArrayPool<OutgoingDelivery>.Shared.Rent(sequenceNumbers.Length);
        try
        {
            var result = request.Entity.ReceiveBySequenceNumber(
                sequenceNumbers, mode, sessionId, buffer.AsSpan(0, sequenceNumbers.Length));
            if (!result.IsSuccess)
            {
                return result.Error;
            }

            // The messages are immutable, so they can be encoded later, without the entity lock.
            var messages = buffer.AsSpan(0, result.Value).ToArray();
            return ManagementResult.Ok((ref writer) => WriteMessages(ref writer, messages));
        }
        finally
        {
            ArrayPool<OutgoingDelivery>.Shared.Return(buffer, clearArray: true);
        }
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
    /// A number without a message counts as nothing: the receive refuses it. A message can only grow between this check and the
    /// receive when another client changes its properties. The reply then exceeds the limit by that growth.
    /// </remarks>
    private static BrokerError CheckReplySize(IMessageEntity entity, long[] sequenceNumbers)
    {
        if (sequenceNumbers.Length == 1)
        {
            return default;
        }

        var size = 0L;
        var found = default(OutgoingDelivery);
        foreach (var sequenceNumber in sequenceNumbers)
        {
            var result = entity.Peek(sequenceNumber, sessionId: null, new Span<OutgoingDelivery>(ref found));
            if (!result.IsSuccess)
            {
                return result.Error;
            }

            if (result.Value == 0 || found.SequenceNumber != sequenceNumber)
            {
                continue;
            }

            size += MessageEntryWriter.GetMaxLength(in found);
            if (size > MaxReplySize)
            {
                return new BrokerError(
                    BrokerErrorCode.MessageSizeExceeded,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"The messages do not fit into one reply of at most {MaxReplySize} bytes. Ask for fewer sequence numbers."));
            }
        }

        return default;
    }

    private static void WriteMessages(ref AmqpWriter writer, OutgoingDelivery[] messages)
    {
        Span<byte> prefixBuffer = stackalloc byte[MessageEntryWriter.PrefixBufferSize];
        var map = writer.BeginMap();
        writer.WriteString("messages"u8);
        var list = writer.BeginList();
        foreach (ref readonly var message in messages.AsSpan())
        {
            MessageEntryWriter.TryWrite(ref writer, in message, omitBody: false, long.MaxValue, prefixBuffer);
        }

        writer.EndList(list, messages.Length);
        writer.EndMap(map, 1);
    }
}
