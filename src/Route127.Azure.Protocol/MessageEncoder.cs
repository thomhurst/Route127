using System.Buffers.Binary;
using System.Text;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>Writes the parts of a delivery that differ from the stored message.</summary>
/// <remarks>
/// On the wire, a delivery is the prefix that <see cref="WritePrefix"/> writes, followed by <see cref="GetPayload"/>, and by the
/// <see cref="EncodedMessage.Chunks"/> of a large message. The methods run while the entity lock is held, so they do not allocate,
/// log or parse strings. The message must come from <see cref="MessageDecoder"/> or <see cref="MessageRewriter"/>.
/// </remarks>
internal static class MessageEncoder
{
    /// <summary>The number of bytes in a delivery tag.</summary>
    public const int DeliveryTagLength = 16;

    /// <summary>
    /// The most message annotations that a delivery adds to those of the sender. Keep it equal to what
    /// <see cref="WriteAnnotations"/> writes.
    /// </summary>
    public const int MaxAddedAnnotations = 6;

    // The fields of the header before the delivery count: durable, priority, ttl and first-acquirer.
    private const int HeaderFieldsFromSender = 4;
    private const int TimeToLiveField = 2;

    // The fields of the properties up to the creation time. The two times are the last of them.
    private const int PropertiesFieldsToCreationTime = 10;
    private const int AbsoluteExpiryTimeField = 8;

    // Two descriptors and two containers with sizes of four bytes, four null fields, a delivery count, four annotations
    // with a value of nine bytes, and the state with a value of five bytes. Each key has a prefix of two bytes, and adds its
    // own length.
    private const int MaxFixedLength = (2 * (3 + 9)) + HeaderFieldsFromSender + 5 + (4 * (9 + 2)) + (5 + 2);

    // A ttl in the header, and the properties: a descriptor, a container with sizes of four bytes, two timestamps and null
    // for the other fields up to the creation time.
    private const int MaxExpiryLength = 5 + (3 + 9) + (2 * 9) + AbsoluteExpiryTimeField;

    // The delivery annotations: a descriptor, a map with sizes of four bytes, a key with a prefix of two bytes, and a uuid.
    private static int LockTokenLength => 3 + 9 + 2 + MessageAnnotationNames.LockToken.Length + 17;

    /// <summary>Returns a size that is enough for the prefix of a delivery.</summary>
    /// <param name="delivery">The delivery.</param>
    /// <param name="withLockToken">The same value as for <see cref="WritePrefix"/>.</param>
    public static int GetMaxPrefixLength(in OutgoingDelivery delivery, bool withLockToken = false) =>
        MaxFixedLength
        + (withLockToken ? LockTokenLength : 0)
        + MessageAnnotationNames.SequenceNumber.Length
        + MessageAnnotationNames.EnqueueSequenceNumber.Length
        + MessageAnnotationNames.EnqueuedTime.Length
        + MessageAnnotationNames.LockedUntil.Length
        + MessageAnnotationNames.MessageState.Length
        + GetMaxDeadLetterSourceLength(delivery.DeadLetterSource)
        + delivery.Message.Sections.Header.Length
        + delivery.Message.Sections.DeliveryAnnotations.Length
        + delivery.Message.Sections.MessageAnnotations.Length
        + (delivery.ExpiresAt is null ? 0 : MaxExpiryLength + delivery.Message.Sections.Properties.Length);

    /// <summary>
    /// Writes a new header, the delivery annotations of the sender and new message annotations. For a message that expires, also
    /// writes new properties.
    /// </summary>
    /// <param name="delivery">The delivery.</param>
    /// <param name="destination">Receives the bytes. <see cref="GetMaxPrefixLength"/> gives a sufficient size.</param>
    /// <param name="withLockToken">
    /// Whether to write the token of a locked message as a delivery annotation. A message on a link has it in the delivery tag.
    /// </param>
    /// <returns>The number of bytes that were written.</returns>
    /// <exception cref="InvalidOperationException">The destination is too small.</exception>
    public static int WritePrefix(in OutgoingDelivery delivery, Span<byte> destination, bool withLockToken = false)
    {
        var writer = new AmqpWriter(destination);
        if (delivery.ExpiresAt is { } expiresAt)
        {
            // Some SDKs use the ttl and others the two times, so all three come from the same values in whole milliseconds.
            var creationTime = AmqpTimestamp.FromDateTime(delivery.EnqueuedTime.UtcDateTime);
            var absoluteExpiryTime = Math.Max(creationTime, AmqpTimestamp.FromDateTime(expiresAt.UtcDateTime));
            WriteHeader(ref writer, delivery, (uint)Math.Min(uint.MaxValue, absoluteExpiryTime - creationTime));
            WriteDeliveryAnnotations(ref writer, delivery, withLockToken);
            WriteAnnotations(ref writer, delivery);
            WriteProperties(ref writer, delivery.Message, creationTime, absoluteExpiryTime);
        }
        else
        {
            WriteHeader(ref writer, delivery, timeToLive: null);
            WriteDeliveryAnnotations(ref writer, delivery, withLockToken);
            WriteAnnotations(ref writer, delivery);
        }

        return (int)writer.BytesWritten;
    }

    /// <summary>
    /// Returns the stored bytes from the properties to the footer, or to the body when that is in chunks. For a message that expires,
    /// the properties are in the prefix, so the payload starts after them.
    /// </summary>
    public static ReadOnlyMemory<byte> GetPayload(in OutgoingDelivery delivery)
    {
        var sections = delivery.Message.Sections;
        var start = sections.Header.Length + sections.DeliveryAnnotations.Length + sections.MessageAnnotations.Length;
        return delivery.Message.Bytes[(delivery.ExpiresAt is null ? start : start + sections.Properties.Length)..];
    }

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

    // A key with a prefix of two bytes, and a string with a prefix of five.
    private static int GetMaxDeadLetterSourceLength(string? source) =>
        source is null ? 0 : MessageAnnotationNames.DeadLetterSource.Length + 2 + 5 + Encoding.UTF8.GetByteCount(source);

    private static bool IsLocked(in OutgoingDelivery delivery) => delivery.LockToken != Guid.Empty;

    private static void WriteHeader(ref AmqpWriter writer, in OutgoingDelivery delivery, uint? timeToLive)
    {
        writer.WriteDescriptor(AmqpDescriptor.Header);
        var list = writer.BeginList();

        // Copying the encoded fields keeps the difference between a default value and one that the sender did not set.
        var fields = OpenFields(delivery.Message.GetSection(delivery.Message.Sections.Header));
        for (var i = 0; i < HeaderFieldsFromSender; i++)
        {
            if (i == TimeToLiveField && timeToLive is { } milliseconds)
            {
                writer.WriteUInt32(milliseconds);
                SkipField(ref fields);
            }
            else
            {
                CopyField(ref writer, ref fields);
            }
        }

        writer.WriteUInt32((uint)delivery.DeliveryCount);
        writer.EndList(list, HeaderFieldsFromSender + 1);
    }

    /// <summary>
    /// Copies the stored section, which has nothing that belongs to the broker. The lock token goes into the same map, because a
    /// message can have only one section of this kind.
    /// </summary>
    private static void WriteDeliveryAnnotations(ref AmqpWriter writer, in OutgoingDelivery delivery, bool withLockToken)
    {
        var section = delivery.Message.GetSection(delivery.Message.Sections.DeliveryAnnotations);
        if (withLockToken && IsLocked(delivery))
        {
            writer.WriteDescriptor(AmqpDescriptor.DeliveryAnnotations);
            var map = writer.BeginMap();
            var count = 1;
            if (!section.IsEmpty)
            {
                var annotations = new AmqpMapReader(section);
                while (annotations.MoveNext())
                {
                    writer.WriteEncoded(annotations.Key);
                    writer.WriteEncoded(annotations.Value);
                    count++;
                }
            }

            writer.WriteSymbol(MessageAnnotationNames.LockToken);
            writer.WriteGuid(delivery.LockToken);
            writer.EndMap(map, count);
        }
        else if (!section.IsEmpty)
        {
            writer.WriteEncoded(section);
        }
    }

    private static void WriteProperties(
        ref AmqpWriter writer, EncodedMessage message, long creationTime, long absoluteExpiryTime)
    {
        writer.WriteDescriptor(AmqpDescriptor.Properties);
        var list = writer.BeginList();

        // Copying the encoded fields keeps the types of the message id and the correlation id.
        var fields = OpenFields(message.GetSection(message.Sections.Properties));
        for (var i = 0; i < AbsoluteExpiryTimeField; i++)
        {
            CopyField(ref writer, ref fields);
        }

        writer.WriteTimestamp(absoluteExpiryTime);
        SkipField(ref fields);
        writer.WriteTimestamp(creationTime);
        SkipField(ref fields);

        var count = PropertiesFieldsToCreationTime;
        for (; !fields.AtEnd; count++)
        {
            CopyField(ref writer, ref fields);
        }

        writer.EndList(list, count);
    }

    /// <summary>Returns a reader for the fields of a section. It is at its end when the message does not have the section.</summary>
    private static AmqpReader OpenFields(ReadOnlySpan<byte> section)
    {
        if (section.IsEmpty)
        {
            return default;
        }

        var reader = new AmqpReader(section);
        reader.ReadDescriptor();
        return reader.ReadList(out _);
    }

    /// <summary>Copies the next field, or writes null when the sender left it out.</summary>
    private static void CopyField(ref AmqpWriter writer, ref AmqpReader fields)
    {
        if (fields.AtEnd)
        {
            writer.WriteNull();
        }
        else
        {
            writer.WriteEncoded(fields.ReadEncodedValue());
        }
    }

    private static void SkipField(ref AmqpReader fields)
    {
        if (!fields.AtEnd)
        {
            fields.Skip();
        }
    }

    private static void WriteAnnotations(ref AmqpWriter writer, in OutgoingDelivery delivery)
    {
        writer.WriteDescriptor(AmqpDescriptor.MessageAnnotations);
        var map = writer.BeginMap();
        var count = 4;

        writer.WriteSymbol(MessageAnnotationNames.SequenceNumber);
        writer.WriteInt64(delivery.SequenceNumber);
        writer.WriteSymbol(MessageAnnotationNames.EnqueueSequenceNumber);
        writer.WriteInt64(delivery.EnqueuedSequenceNumber);
        writer.WriteSymbol(MessageAnnotationNames.EnqueuedTime);
        writer.WriteTimestamp(AmqpTimestamp.FromDateTime(delivery.EnqueuedTime.UtcDateTime));

        // .NET casts the value to an enumeration based on int, which fails for every other integer type.
        writer.WriteSymbol(MessageAnnotationNames.MessageState);
        writer.WriteInt32((int)delivery.State);
        if (IsLocked(delivery))
        {
            count++;
            writer.WriteSymbol(MessageAnnotationNames.LockedUntil);
            writer.WriteTimestamp(AmqpTimestamp.FromDateTime(delivery.LockedUntil.UtcDateTime));
        }

        if (delivery.DeadLetterSource is { } source)
        {
            count++;
            writer.WriteSymbol(MessageAnnotationNames.DeadLetterSource);
            writer.WriteString(source.AsSpan());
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
