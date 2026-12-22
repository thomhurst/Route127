using System.Buffers.Binary;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>Writes the parts of a delivery that differ from the stored message.</summary>
/// <remarks>
/// On the wire, a delivery is the prefix that <see cref="WritePrefix"/> writes, followed by <see cref="GetPayload"/>. The
/// methods run while the entity lock is held, so they do not allocate, log or parse strings. The message must come from
/// <see cref="MessageDecoder"/> or <see cref="MessageRewriter"/>.
/// </remarks>
internal static class MessageEncoder
{
    /// <summary>The number of bytes in a delivery tag.</summary>
    public const int DeliveryTagLength = 16;

    // The fields of the header before the delivery count: durable, priority, ttl and first-acquirer.
    private const int HeaderFieldsFromSender = 4;

    // Two descriptors and two containers with sizes of four bytes, four null fields, a delivery count, and four annotations
    // with a value of nine bytes and a key with a prefix of two bytes. The keys add their own lengths.
    private const int MaxFixedLength = (2 * (3 + 9)) + HeaderFieldsFromSender + 5 + (4 * (9 + 2));

    /// <summary>Returns a size that is enough for the prefix of any delivery of a message.</summary>
    public static int GetMaxPrefixLength(EncodedMessage message) =>
        MaxFixedLength
        + MessageAnnotationNames.SequenceNumber.Length
        + MessageAnnotationNames.EnqueueSequenceNumber.Length
        + MessageAnnotationNames.EnqueuedTime.Length
        + MessageAnnotationNames.LockedUntil.Length
        + message.Sections.Header.Length
        + message.Sections.MessageAnnotations.Length;

    /// <summary>Writes a new header and new message annotations.</summary>
    /// <param name="delivery">The delivery.</param>
    /// <param name="destination">Receives the bytes. <see cref="GetMaxPrefixLength"/> gives a sufficient size.</param>
    /// <returns>The number of bytes that were written.</returns>
    /// <exception cref="InvalidOperationException">The destination is too small.</exception>
    public static int WritePrefix(in OutgoingDelivery delivery, Span<byte> destination)
    {
        var writer = new AmqpWriter(destination);
        WriteHeader(ref writer, delivery);
        WriteAnnotations(ref writer, delivery);
        return (int)writer.BytesWritten;
    }

    /// <summary>Returns the stored bytes from the properties to the footer.</summary>
    public static ReadOnlyMemory<byte> GetPayload(EncodedMessage message) =>
        message.Bytes[(message.Sections.Header.Length + message.Sections.MessageAnnotations.Length)..];

    /// <summary>
    /// Writes the delivery tag. It is the lock token, or a value that is unique in the entity for a delivery without a lock.
    /// </summary>
    /// <param name="delivery">The delivery.</param>
    /// <param name="destination">Receives <see cref="DeliveryTagLength"/> bytes.</param>
    public static void WriteDeliveryTag(in OutgoingDelivery delivery, Span<byte> destination)
    {
        destination = destination[..DeliveryTagLength];
        if (IsLocked(delivery))
        {
            // This is the order of Guid.ToByteArray. AMQP uuid values use the other one.
            delivery.LockToken.TryWriteBytes(destination);
            return;
        }

        // A link receives from one entity, which removes the message with this delivery. So the sequence number never comes
        // twice, and there is no need for random numbers under the entity lock.
        destination.Clear();
        BinaryPrimitives.WriteInt64BigEndian(destination[8..], delivery.SequenceNumber);
    }

    private static bool IsLocked(in OutgoingDelivery delivery) => delivery.LockToken != Guid.Empty;

    private static void WriteHeader(ref AmqpWriter writer, in OutgoingDelivery delivery)
    {
        writer.WriteDescriptor(AmqpDescriptor.Header);
        var list = writer.BeginList();

        // Copying the encoded fields keeps the difference between a default value and one that the sender did not set.
        var copied = 0;
        var section = delivery.Message.GetSection(delivery.Message.Sections.Header);
        if (!section.IsEmpty)
        {
            var reader = new AmqpReader(section);
            reader.ReadDescriptor();
            var fields = reader.ReadList(out var count);
            for (; copied < Math.Min(count, HeaderFieldsFromSender); copied++)
            {
                writer.WriteEncoded(fields.ReadEncodedValue());
            }
        }

        for (; copied < HeaderFieldsFromSender; copied++)
        {
            writer.WriteNull();
        }

        writer.WriteUInt32((uint)delivery.DeliveryCount);
        writer.EndList(list, HeaderFieldsFromSender + 1);
    }

    private static void WriteAnnotations(ref AmqpWriter writer, in OutgoingDelivery delivery)
    {
        writer.WriteDescriptor(AmqpDescriptor.MessageAnnotations);
        var map = writer.BeginMap();
        var count = 3;

        writer.WriteSymbol(MessageAnnotationNames.SequenceNumber);
        writer.WriteInt64(delivery.SequenceNumber);
        writer.WriteSymbol(MessageAnnotationNames.EnqueueSequenceNumber);
        writer.WriteInt64(delivery.EnqueuedSequenceNumber);
        writer.WriteSymbol(MessageAnnotationNames.EnqueuedTime);
        writer.WriteTimestamp(AmqpTimestamp.FromDateTime(delivery.EnqueuedTime.UtcDateTime));
        if (IsLocked(delivery))
        {
            count++;
            writer.WriteSymbol(MessageAnnotationNames.LockedUntil);
            writer.WriteTimestamp(AmqpTimestamp.FromDateTime(delivery.LockedUntil.UtcDateTime));
        }

        var section = delivery.Message.GetSection(delivery.Message.Sections.MessageAnnotations);
        if (!section.IsEmpty)
        {
            var reader = new AmqpReader(section);
            reader.ReadDescriptor();
            var pairs = reader.ReadMap(out var fromSender);
            writer.WriteEncoded(pairs.Remaining);
            count += fromSender;
        }

        writer.EndMap(map, count);
    }
}
