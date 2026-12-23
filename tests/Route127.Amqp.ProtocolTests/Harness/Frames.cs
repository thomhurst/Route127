using System.Buffers;
using System.Buffers.Binary;
using System.Text;

namespace Route127.Amqp.ProtocolTests;

/// <summary>Creates the bytes that a client sends.</summary>
/// <remarks>
/// The frame header is always written here, not by the engine. The bodies of ordinary frames come from our codec. Tests of the
/// encoding itself pass literal bytes to <see cref="Raw"/>, because a defect in the codec could otherwise hide itself.
/// </remarks>
internal static class Frames
{
    public const byte Amqp = 0;
    public const byte Sasl = 1;

    public static readonly byte[] AmqpHeader = [0x41, 0x4d, 0x51, 0x50, 0, 1, 0, 0];

    public static readonly byte[] SaslHeader = [0x41, 0x4d, 0x51, 0x50, 3, 1, 0, 0];

    public static readonly byte[] Empty = Raw([]);

    /// <summary>A frame with any body. The size and the data offset can be wrong on purpose.</summary>
    public static byte[] Raw(ReadOnlySpan<byte> body, ushort channel = 0, byte type = Amqp, byte dataOffset = 2, uint? size = null)
    {
        var frame = new byte[8 + body.Length];
        BinaryPrimitives.WriteUInt32BigEndian(frame, size ?? (uint)frame.Length);
        frame[4] = dataOffset;
        frame[5] = type;
        BinaryPrimitives.WriteUInt16BigEndian(frame.AsSpan(6), channel);
        body.CopyTo(frame.AsSpan(8));
        return frame;
    }

    public static byte[] Encode<T>(scoped in T performative, ushort channel = 0, byte type = Amqp, ReadOnlySpan<byte> payload = default)
        where T : IAmqpPerformative, allows ref struct
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        performative.WriteTo(ref writer);
        writer.Flush();
        writer.Dispose();
        output.Write(payload);
        return Raw(output.WrittenSpan, channel, type);
    }

    public static byte[] SaslInit(string mechanism, string? response = null) => Encode(
        new SaslInit
        {
            Mechanism = Encoding.ASCII.GetBytes(mechanism),
            InitialResponse = response is null ? default(AmqpOptionalBytes) : Encoding.UTF8.GetBytes(response).AsSpan(),
        },
        type: Sasl);

    public static byte[] Open(
        ushort channel = 0, uint maxFrameSize = 65_536, ushort channelMax = ushort.MaxValue, uint? idleTimeOut = null, string? hostname = null) => Encode(
        new AmqpOpen
        {
            ContainerId = "client"u8,
            Hostname = hostname is null ? default(AmqpOptionalBytes) : Encoding.UTF8.GetBytes(hostname).AsSpan(),
            MaxFrameSize = maxFrameSize,
            ChannelMax = channelMax,
            IdleTimeOut = idleTimeOut,
        },
        channel);

    /// <summary>An open frame whose properties are the given bytes.</summary>
    public static byte[] OpenWithProperties(ReadOnlySpan<byte> properties)
    {
        // The container id is empty, and the other eight fields are null.
        ReadOnlySpan<byte> fields = [0xa1, 0x00, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40];
        var body = new byte[12 + fields.Length + properties.Length];
        body[1] = 0x53;
        body[2] = 0x10;
        body[3] = 0xd0;
        BinaryPrimitives.WriteInt32BigEndian(body.AsSpan(4), 4 + fields.Length + properties.Length);
        BinaryPrimitives.WriteInt32BigEndian(body.AsSpan(8), 10);
        fields.CopyTo(body.AsSpan(12));
        properties.CopyTo(body.AsSpan(12 + fields.Length));
        return Raw(body);
    }

    public static byte[] Begin(ushort channel = 0, uint nextOutgoingId = 0, uint incomingWindow = 5_000, uint handleMax = uint.MaxValue) => Encode(
        new AmqpBegin { NextOutgoingId = nextOutgoingId, IncomingWindow = incomingWindow, OutgoingWindow = 5_000, HandleMax = handleMax }, channel);

    /// <summary>An attach of a client that sends.</summary>
    public static byte[] AttachSender(
        uint handle,
        string? name = null,
        ushort channel = 0,
        AmqpReceiverSettleMode receiverSettleMode = AmqpReceiverSettleMode.First,
        ReadOnlySpan<byte> source = default,
        ReadOnlySpan<byte> unsettled = default,
        string address = "queue") => Encode(
        new AmqpAttach
        {
            Name = Encoding.UTF8.GetBytes(name ?? $"sender-{handle}"),
            Handle = handle,
            ReceiverSettleMode = receiverSettleMode,
            Source = source,
            Target = Target(address),
            Unsettled = unsettled,
            InitialDeliveryCount = 0,
        },
        channel);

    /// <summary>An attach of a client that receives.</summary>
    public static byte[] AttachReceiver(
        uint handle,
        string? name = null,
        ushort channel = 0,
        AmqpSenderSettleMode senderSettleMode = AmqpSenderSettleMode.Mixed,
        AmqpReceiverSettleMode receiverSettleMode = AmqpReceiverSettleMode.First,
        ReadOnlySpan<byte> target = default,
        ReadOnlySpan<byte> unsettled = default,
        string address = "queue") => Encode(
        new AmqpAttach
        {
            Name = Encoding.UTF8.GetBytes(name ?? $"receiver-{handle}"),
            Handle = handle,
            IsReceiver = true,
            SenderSettleMode = senderSettleMode,
            ReceiverSettleMode = receiverSettleMode,
            Source = Source(address),
            Target = target,
            Unsettled = unsettled,
        },
        channel);

    public static byte[] Transfer(
        uint handle,
        uint? deliveryId,
        string? tag,
        ReadOnlySpan<byte> payload,
        bool? settled = null,
        bool more = false,
        bool aborted = false,
        bool resume = false,
        uint? messageFormat = null,
        AmqpReceiverSettleMode? receiverSettleMode = null,
        ushort channel = 0) => Encode(
        new AmqpTransfer
        {
            Handle = handle,
            DeliveryId = deliveryId,
            DeliveryTag = tag is null ? default(AmqpOptionalBytes) : Encoding.ASCII.GetBytes(tag).AsSpan(),
            MessageFormat = messageFormat,
            Settled = settled,
            More = more,
            Aborted = aborted,
            Resume = resume,
            ReceiverSettleMode = receiverSettleMode,
        },
        channel,
        payload: payload);

    /// <summary>A flow for a session, without a link.</summary>
    public static byte[] SessionFlow(bool echo = false, uint nextOutgoingId = 0, uint incomingWindow = 5_000, uint nextIncomingId = 1, ushort channel = 0) => Encode(
        new AmqpFlow
        {
            NextIncomingId = nextIncomingId,
            IncomingWindow = incomingWindow,
            NextOutgoingId = nextOutgoingId,
            OutgoingWindow = 5_000,
            Echo = echo,
        },
        channel);

    public static byte[] LinkFlow(
        uint handle, uint? credit, uint deliveryCount = 0, bool drain = false, bool echo = false, uint nextIncomingId = 1, uint incomingWindow = 5_000) => Encode(
        new AmqpFlow
        {
            NextIncomingId = nextIncomingId,
            IncomingWindow = incomingWindow,
            OutgoingWindow = 5_000,
            Handle = handle,
            DeliveryCount = deliveryCount,
            LinkCredit = credit,
            Drain = drain,
            Echo = echo,
        });

    /// <summary>A disposition of a client that receives.</summary>
    public static byte[] Disposition(uint first, uint? last = null, ReadOnlySpan<byte> state = default, bool settled = false) =>
        Encode(new AmqpDisposition { IsReceiver = true, First = first, Last = last, Settled = settled, State = state });

    public static byte[] Detach(uint handle, ushort channel = 0) => Encode(new AmqpDetach { Handle = handle, Closed = true }, channel);

    public static byte[] End(ushort channel = 0) => Encode(default(AmqpEnd), channel);

    public static byte[] Close() => Encode(default(AmqpClose));

    /// <summary>A message with one data section, written as literal bytes.</summary>
    public static byte[] Message(ReadOnlySpan<byte> data)
    {
        var message = new byte[8 + data.Length];
        message[1] = 0x53;
        message[2] = 0x75;
        message[3] = 0xb0;
        BinaryPrimitives.WriteInt32BigEndian(message.AsSpan(4), data.Length);
        data.CopyTo(message.AsSpan(8));
        return message;
    }

    public static byte[] Message(string text) => Message(Encoding.UTF8.GetBytes(text));

    public static byte[] Source(string address)
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        new AmqpSource { Address = Encoding.UTF8.GetBytes(address).AsSpan() }.WriteTo(ref writer);
        writer.Flush();
        writer.Dispose();
        return output.WrittenSpan.ToArray();
    }

    public static byte[] Target(string address)
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        new AmqpTarget { Address = Encoding.UTF8.GetBytes(address).AsSpan() }.WriteTo(ref writer);
        writer.Flush();
        writer.Dispose();
        return output.WrittenSpan.ToArray();
    }
}
