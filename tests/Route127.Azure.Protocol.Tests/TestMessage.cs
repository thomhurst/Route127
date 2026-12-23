using System.Buffers;
using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Builds encoded messages and looks into them.</summary>
internal static class TestMessage
{
    public const string Data = "00 53 75 a0 02 01 02";
    public const string Footer = "00 53 78 c1 05 02 a3 01 66 41";

    public static byte[] Join(params byte[][] sections) => [.. sections.SelectMany(section => section)];

    public static string Join(IEnumerable<string> pairs) => string.Join(';', pairs);

    public static byte[] Section(ulong descriptor, Wire.WriteAction writeValue) => Wire.Bytes(Wire.Write((ref AmqpWriter writer) =>
    {
        writer.WriteDescriptor(descriptor);
        writeValue(ref writer);
    }));

    public static byte[] Annotations(params (string Key, string Value)[] entries) => Section(
        AmqpDescriptor.MessageAnnotations, (ref AmqpWriter writer) => WriteMap(ref writer, entries, isSymbol: true));

    public static byte[] DeliveryAnnotations(params (string Key, string Value)[] entries) => Section(
        AmqpDescriptor.DeliveryAnnotations, (ref AmqpWriter writer) => WriteMap(ref writer, entries, isSymbol: true));

    public static byte[] ApplicationProperties(params (string Key, string Value)[] entries) => Section(
        AmqpDescriptor.ApplicationProperties, (ref AmqpWriter writer) => WriteMap(ref writer, entries, isSymbol: false));

    /// <summary>Builds the properties section. The key is the position of the field, and the value is encoded.</summary>
    public static byte[] Properties(params (int Field, string Value)[] fields) => Section(
        AmqpDescriptor.Properties,
        (ref AmqpWriter writer) =>
        {
            var list = writer.BeginList();
            for (var i = 0; i < 13; i++)
            {
                writer.WriteEncoded(Wire.Bytes(fields.FirstOrDefault(field => field.Field == i, (Field: i, Value: "40")).Value));
            }

            writer.EndList(list, 13);
        });

    public static string Text(string value) => Wire.Write((ref AmqpWriter writer) => writer.WriteString(value));

    public static string Number(long value) => Wire.Write((ref AmqpWriter writer) => writer.WriteInt64(value));

    public static EnqueueItem Decode(params byte[][] sections) =>
        MessageDecoder.TryDecode(Join(sections), addMissingId: false, out var item, out var error)
            ? item
            : throw new InvalidOperationException(error.Text);

    /// <summary>Decodes a message that gets a new id when it has none.</summary>
    public static EnqueueItem DecodeWithId(params byte[][] sections) =>
        MessageDecoder.TryDecode(Join(sections), addMissingId: true, out var item, out var error)
            ? item
            : throw new InvalidOperationException(error.Text);

    /// <summary>Returns the text of the message id in the stored bytes, or null.</summary>
    public static string? ReadId(EncodedMessage message) => message.Sections.Properties.Length == 0
        ? null
        : MessageIdText.Read(AmqpMessageProperties.Decode(message.GetSection(message.Sections.Properties)).MessageId);

    /// <summary>Changes the properties of a message, which must succeed.</summary>
    public static EncodedMessage Rewrite(EncodedMessage message, IReadOnlyList<PropertyChange> changes)
    {
        var result = new MessageRewriter().Apply(message, changes);
        return result.IsSuccess ? result.Value : throw new InvalidOperationException(result.Error.Detail);
    }

    /// <summary>Builds a delivery without a lock from encoded sections.</summary>
    public static OutgoingDelivery CreateDelivery(long number, params byte[][] sections) => new()
    {
        Message = Decode(sections).Message,
        SequenceNumber = number,
        EnqueuedSequenceNumber = number,
        EnqueuedTime = DateTimeOffset.FromUnixTimeMilliseconds(0x0102),
    };

    /// <summary>Builds a data section with a number of zero bytes.</summary>
    public static byte[] CreateBody(int size)
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        writer.WriteDescriptor(AmqpDescriptor.Data);
        writer.WriteBinary(new byte[size]);
        writer.Flush();
        writer.Dispose();
        return output.WrittenSpan.ToArray();
    }

    /// <summary>Returns the reason why a message cannot be decoded, or the default value.</summary>
    public static MessageDecodeError GetError(params byte[][] sections)
    {
        MessageDecoder.TryDecode(Join(sections), addMissingId: false, out _, out var error);
        return error;
    }

    /// <summary>Builds a map section with different short keys. Each value is <c>true</c>.</summary>
    public static byte[] ManyPairs(ulong descriptor, int count)
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        writer.WriteDescriptor(descriptor);
        var map = writer.BeginMap();
        for (var i = 0; i < count; i++)
        {
            if (descriptor is AmqpDescriptor.MessageAnnotations or AmqpDescriptor.DeliveryAnnotations)
            {
                writer.WriteSymbol($"{i:x4}");
            }
            else
            {
                writer.WriteString($"{i:x4}");
            }

            writer.WriteBoolean(true);
        }

        writer.EndMap(map, count);
        writer.Flush();
        writer.Dispose();
        return output.WrittenSpan.ToArray();
    }

    /// <summary>Builds the data section of a batch that holds one encoded message.</summary>
    public static byte[] BatchEntry(byte[] message, bool hasLongSize = false) => message.Length <= byte.MaxValue && !hasLongSize
        ? [0x00, 0x53, 0x75, 0xa0, (byte)message.Length, .. message]
        : [0x00, 0x53, 0x75, 0xb0, (byte)(message.Length >> 24), (byte)(message.Length >> 16), (byte)(message.Length >> 8), (byte)message.Length, .. message];

    public static string Hex(EncodedMessage message, SectionRange range) => Wire.Hex(message.GetSection(range));

    /// <summary>Returns the pairs of a map section as "key=value" in their order, with the value in hexadecimal.</summary>
    public static string Pairs(ReadOnlySpan<byte> section)
    {
        var pairs = new List<string>();
        var map = new AmqpMapReader(section);
        while (map.MoveNext())
        {
            pairs.Add($"{new AmqpReader(map.Key).ReadString()}={Wire.Hex(map.Value)}");
        }

        return Join(pairs);
    }

    /// <summary>Checks that the ranges cover the message in order and without gaps.</summary>
    public static bool HasNoGaps(EncodedMessage message)
    {
        var s = message.Sections;
        var position = 0;
        foreach (var range in new[] { s.Header, s.DeliveryAnnotations, s.MessageAnnotations, s.Properties, s.ApplicationProperties, s.Body, s.Footer })
        {
            if (range.Offset != position)
            {
                return false;
            }

            position += range.Length;
        }

        return position == message.Bytes.Length;
    }

    public static void WriteMap(ref AmqpWriter writer, (string Key, string Value)[] entries, bool isSymbol)
    {
        var map = writer.BeginMap();
        foreach (var (key, value) in entries)
        {
            if (isSymbol)
            {
                writer.WriteSymbol(key);
            }
            else
            {
                writer.WriteString(key);
            }

            writer.WriteEncoded(Wire.Bytes(value));
        }

        writer.EndMap(map, entries.Length);
    }
}
