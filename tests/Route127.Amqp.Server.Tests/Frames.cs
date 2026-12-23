using System.Text;

namespace Route127.Amqp.Server.Tests;

/// <summary>Creates the bytes that a client sends.</summary>
internal static class Frames
{
    public static readonly byte[] SaslHeader = "AMQP\x03\x01\x00\x00"u8.ToArray();

    public static readonly byte[] AmqpHeader = "AMQP\x00\x01\x00\x00"u8.ToArray();

    public static readonly byte[] Heartbeat = Raw([]);

    public static byte[] Encode<T>(scoped in T performative, ushort channel = 0, FrameType type = FrameType.Amqp)
        where T : IAmqpPerformative, allows ref struct
    {
        var buffer = new FrameBuffer();
        buffer.TryAppend(type, channel, performative, int.MaxValue);
        return buffer.Take().ToArray();
    }

    /// <summary>A frame with any body and header.</summary>
    public static byte[] Raw(byte[] body, ushort channel = 0, byte type = 0, byte dataOffset = 2, uint? size = null)
    {
        var frame = new byte[8 + body.Length];
        FrameBuffer.WriteHeader(frame, (int)(size ?? (uint)frame.Length), (FrameType)type, channel);
        frame[4] = dataOffset;
        body.CopyTo(frame, 8);
        return frame;
    }

    public static byte[] SaslInit(string mechanism, byte[]? response = null, string? hostname = null) =>
        Encode(
            new SaslInit
            {
                Mechanism = Encoding.ASCII.GetBytes(mechanism),
                InitialResponse = response is null ? default(AmqpOptionalBytes) : response.AsSpan(),
                Hostname = hostname is null ? default(AmqpOptionalBytes) : Encoding.UTF8.GetBytes(hostname).AsSpan(),
            },
            type: FrameType.Sasl);

    public static byte[] Open(
        uint maxFrameSize = 65_536, ushort channelMax = ushort.MaxValue, uint? idleTimeOut = null, string? hostname = null, ushort channel = 0) =>
        Encode(
            new AmqpOpen
            {
                ContainerId = "client"u8,
                Hostname = hostname is null ? default(AmqpOptionalBytes) : Encoding.UTF8.GetBytes(hostname).AsSpan(),
                MaxFrameSize = maxFrameSize,
                ChannelMax = channelMax,
                IdleTimeOut = idleTimeOut,
            },
            channel);

    public static byte[] Begin(
        ushort channel = 0, uint nextOutgoingId = 0, uint incomingWindow = 5000, uint outgoingWindow = 5000, uint handleMax = uint.MaxValue) =>
        Encode(
            new AmqpBegin
            {
                NextOutgoingId = nextOutgoingId,
                IncomingWindow = incomingWindow,
                OutgoingWindow = outgoingWindow,
                HandleMax = handleMax,
            },
            channel);

    public static byte[] Attach(uint handle, bool isReceiver = false, ushort channel = 0, string name = "link", string address = "q")
    {
        var terminus = new FrameBuffer();
        var writer = new AmqpWriter(terminus);
        new AmqpTarget { Address = Encoding.UTF8.GetBytes(address) }.WriteTo(ref writer);
        writer.Flush();
        var target = terminus.Take();
        var source = default(ReadOnlySpan<byte>);
        if (isReceiver)
        {
            writer = new AmqpWriter(terminus);
            new AmqpSource { Address = Encoding.UTF8.GetBytes(address) }.WriteTo(ref writer);
            writer.Flush();
            source = terminus.Take();
        }

        return Encode(
            new AmqpAttach
            {
                Name = Encoding.UTF8.GetBytes(name),
                Handle = handle,
                IsReceiver = isReceiver,
                Source = source,
                Target = target,
                InitialDeliveryCount = isReceiver ? null : 0,
            },
            channel);
    }

    public static byte[] Transfer(uint handle, uint deliveryId = 0, ushort channel = 0, bool more = false) =>
        Encode(new AmqpTransfer { Handle = handle, DeliveryId = deliveryId, DeliveryTag = "t"u8, More = more }, channel);

    /// <summary>A transfer frame with content.</summary>
    public static byte[] Transfer(
        uint handle, uint? deliveryId, string? tag, byte[] payload, bool more = false, bool? settled = null, bool aborted = false, uint? format = null, byte[]? state = null)
    {
        var frame = Encode(new AmqpTransfer
        {
            Handle = handle,
            DeliveryId = deliveryId,
            DeliveryTag = tag is null ? default(AmqpOptionalBytes) : Encoding.ASCII.GetBytes(tag).AsSpan(),
            MessageFormat = format,
            Settled = settled,
            More = more,
            Aborted = aborted,
            State = state,
        });
        return Raw([.. frame.AsSpan(8), .. payload]);
    }

    /// <summary>A flow frame of a client that receives.</summary>
    public static byte[] Credit(
        uint handle, uint? credit, uint? deliveryCount = 0, bool drain = false, bool echo = false, uint nextIncomingId = 1, uint incomingWindow = 5000) =>
        Encode(new AmqpFlow
        {
            NextIncomingId = nextIncomingId,
            IncomingWindow = incomingWindow,
            OutgoingWindow = 5000,
            Handle = handle,
            DeliveryCount = deliveryCount,
            LinkCredit = credit,
            Drain = drain,
            Echo = echo,
        });

    public static byte[] Disposition(uint first, uint? last, byte[]? state, bool settled = false, bool isReceiver = true) =>
        Encode(new AmqpDisposition { IsReceiver = isReceiver, First = first, Last = last, Settled = settled, State = state });

    public static byte[] Flow(
        uint? handle = null, bool echo = false, uint? nextIncomingId = 1, uint incomingWindow = 5000, uint nextOutgoingId = 0, ushort channel = 0) =>
        Encode(
            new AmqpFlow
            {
                NextIncomingId = nextIncomingId,
                IncomingWindow = incomingWindow,
                NextOutgoingId = nextOutgoingId,
                OutgoingWindow = 5000,
                Handle = handle,
                Echo = echo,
            },
            channel);

    public static byte[] Disposition(uint first, ushort channel = 0) =>
        Encode(new AmqpDisposition { IsReceiver = true, First = first, Settled = true }, channel);

    public static byte[] Detach(uint handle, ushort channel = 0) => Encode(new AmqpDetach { Handle = handle, Closed = true }, channel);

    public static byte[] End(ushort channel = 0) => Encode(default(AmqpEnd), channel);

    public static byte[] Close(ushort channel = 0) => Encode(default(AmqpClose), channel);
}
