using System.Buffers;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Management;

/// <summary>Writes the entries of the list <c>messages</c> in a reply. Each is a map with one complete encoded message.</summary>
internal static class MessageEntryWriter
{
    /// <summary>A size for the buffer of <see cref="TryWrite"/> that is enough for the prefix of most messages.</summary>
    public const int PrefixBufferSize = 512;

    // The largest size of a map with the key "message" and the start of a binary.
    private const int MaxOverhead = 9 + 9 + 5;

    // The key "lock-token" and a uuid.
    private const int LockTokenLength = 12 + 17;

    /// <summary>Returns a size that is enough for the entry of a message, with or without a lock.</summary>
    /// <remarks>It always counts the lock token, so it is a little too large for a message without a lock.</remarks>
    public static long GetMaxLength(in OutgoingDelivery message) =>
        (long)MaxOverhead + LockTokenLength + MessageEncoder.GetMaxPrefixLength(in message, withLockToken: true) + MessageEncoder.GetPayload(in message).Length
        + (message.Message.Chunks?.Length ?? 0);

    /// <summary>
    /// Writes one entry. It has the key <c>lock-token</c> only when the message is locked. The chunks of a large message are not
    /// copied, but become <see cref="AmqpWriter.External"/>.
    /// </summary>
    /// <param name="writer">The writer, inside the list.</param>
    /// <param name="message">The message.</param>
    /// <param name="omitBody">Whether to leave out the sections of the body.</param>
    /// <param name="maxBytesWritten">
    /// The largest <see cref="AmqpWriter.BytesWritten"/> after the entry. It also counts what was written before the list.
    /// </param>
    /// <param name="prefixBuffer">Memory that the method can use. A larger prefix gets its own.</param>
    /// <returns>False when the entry does not fit. Then nothing was written.</returns>
    public static bool TryWrite(
        ref AmqpWriter writer, in OutgoingDelivery message, bool omitBody, long maxBytesWritten, scoped Span<byte> prefixBuffer)
    {
        byte[]? rented = null;
        var maxPrefixLength = MessageEncoder.GetMaxPrefixLength(in message, withLockToken: true);
        if (maxPrefixLength > prefixBuffer.Length)
        {
            prefixBuffer = rented = ArrayPool<byte>.Shared.Rent(maxPrefixLength);
        }

        try
        {
            // Go reads the token only from the annotations of the message, and the other SDKs from the key "lock-token".
            // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/message.go#L442-L446
            ReadOnlySpan<byte> prefix = prefixBuffer[..MessageEncoder.WritePrefix(in message, prefixBuffer, withLockToken: true)];

            // The payload ends with the body and the footer.
            var start = MessageEncoder.GetPayload(in message).Span;
            ReadOnlySpan<byte> end = default;
            var chunks = message.Message.Chunks;
            if (chunks is not null && omitBody)
            {
                end = chunks.Footer.Span;
                chunks = null;
            }
            else if (omitBody)
            {
                var sections = message.Message.Sections;
                end = start[^sections.Footer.Length..];
                start = start[..^(sections.Body.Length + sections.Footer.Length)];
            }

            var isLocked = message.LockToken != Guid.Empty;
            var length = prefix.Length + start.Length + end.Length;
            var total = (long)length + (chunks?.Length ?? 0);
            if (writer.BytesWritten + MaxOverhead + (isLocked ? LockTokenLength : 0) + total > maxBytesWritten)
            {
                return false;
            }

            var entry = writer.BeginMap();
            writer.WriteString("message"u8);
            var destination = chunks is null ? writer.ReserveBinary(length) : writer.ReserveBinary(length, chunks.Content);
            prefix.CopyTo(destination);
            start.CopyTo(destination[prefix.Length..]);
            end.CopyTo(destination[(prefix.Length + start.Length)..]);
            if (isLocked)
            {
                writer.WriteString("lock-token"u8);
                writer.WriteGuid(message.LockToken);
            }

            writer.EndMap(entry, isLocked ? 2 : 1);
            return true;
        }
        finally
        {
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }
}
