using System.Text;

namespace Route127.Amqp.ProtocolTests;

/// <summary>A frame of the server that a test can expect.</summary>
internal interface IServerFrame<TSelf>
    where TSelf : IServerFrame<TSelf>
{
    static abstract ulong Code { get; }

    static abstract TSelf Decode(RawFrame frame);
}

/// <summary>A frame as it arrived.</summary>
/// <param name="Type">0 for AMQP and 1 for SASL.</param>
/// <param name="Channel">The channel.</param>
/// <param name="Body">Everything after the header.</param>
internal sealed record RawFrame(byte Type, ushort Channel, byte[] Body)
{
    /// <summary>The descriptor of the performative, or 0 for an empty frame.</summary>
    public ulong Code => Body.Length == 0 ? 0 : AmqpDescriptor.Peek(Body).Code;

    /// <summary>The name of the performative, with the error if it has one.</summary>
    public string Describe() => Code switch
    {
        0 => "an empty frame",
        AmqpDescriptor.Open => "Open",
        AmqpDescriptor.Begin => "Begin",
        AmqpDescriptor.Attach => "Attach",
        AmqpDescriptor.Flow => "Flow",
        AmqpDescriptor.Transfer => "Transfer",
        AmqpDescriptor.Disposition => "Disposition",
        AmqpDescriptor.Detach => $"Detach ({Detach.Decode(this).Error?.ToString() ?? "no error"})",
        AmqpDescriptor.End => $"End ({End.Decode(this).Error?.ToString() ?? "no error"})",
        AmqpDescriptor.Close => $"Close ({Close.Decode(this).Error?.ToString() ?? "no error"})",
        var code => $"0x{code:x}",
    };
}

internal sealed record Error(string Condition, string? Description)
{
    public static Error? Decode(ReadOnlySpan<byte> encoded)
    {
        if (encoded.IsEmpty)
        {
            return null;
        }

        var error = AmqpError.Decode(encoded);
        return new Error(
            Encoding.ASCII.GetString(error.Condition), error.Description.HasValue ? Encoding.UTF8.GetString(error.Description.Value) : null);
    }
}

internal sealed record Mechanisms(string[] Names) : IServerFrame<Mechanisms>
{
    public static ulong Code => AmqpDescriptor.SaslMechanisms;

    public static Mechanisms Decode(RawFrame frame)
    {
        var names = new List<string>();
        foreach (var name in new AmqpSymbolReader(SaslMechanisms.Decode(frame.Body).Mechanisms))
        {
            names.Add(Encoding.ASCII.GetString(name));
        }

        return new Mechanisms([.. names]);
    }
}

internal sealed record Outcome(byte ResultCode) : IServerFrame<Outcome>
{
    public static ulong Code => AmqpDescriptor.SaslOutcome;

    public static Outcome Decode(RawFrame frame) => new(SaslOutcome.Decode(frame.Body).Code);
}

internal sealed record Open(string ContainerId, uint MaxFrameSize, ushort ChannelMax, uint? IdleTimeOut) : IServerFrame<Open>
{
    public static ulong Code => AmqpDescriptor.Open;

    public static Open Decode(RawFrame frame)
    {
        var open = AmqpOpen.Decode(frame.Body);
        return new Open(Encoding.UTF8.GetString(open.ContainerId), open.MaxFrameSize, open.ChannelMax, open.IdleTimeOut);
    }
}

internal sealed record Begin(ushort Channel, ushort? RemoteChannel, uint NextOutgoingId, uint IncomingWindow, uint OutgoingWindow, uint HandleMax)
    : IServerFrame<Begin>
{
    public static ulong Code => AmqpDescriptor.Begin;

    public static Begin Decode(RawFrame frame)
    {
        var begin = AmqpBegin.Decode(frame.Body);
        return new Begin(frame.Channel, begin.RemoteChannel, begin.NextOutgoingId, begin.IncomingWindow, begin.OutgoingWindow, begin.HandleMax);
    }
}

internal sealed record Attach(
    ushort Channel, string Name, uint Handle, bool IsReceiver, bool HasSource, bool HasTarget, bool HasUnsettled, uint? InitialDeliveryCount, ulong? MaxMessageSize)
    : IServerFrame<Attach>
{
    public static ulong Code => AmqpDescriptor.Attach;

    public static Attach Decode(RawFrame frame)
    {
        var attach = AmqpAttach.Decode(frame.Body);
        return new Attach(
            frame.Channel,
            Encoding.UTF8.GetString(attach.Name),
            attach.Handle,
            attach.IsReceiver,
            !attach.Source.IsEmpty,
            !attach.Target.IsEmpty,
            !attach.Unsettled.IsEmpty,
            attach.InitialDeliveryCount,
            attach.MaxMessageSize);
    }
}

internal sealed record Flow(
    ushort Channel, uint? NextIncomingId, uint IncomingWindow, uint NextOutgoingId, uint? Handle, uint? DeliveryCount, uint? LinkCredit, bool Drain)
    : IServerFrame<Flow>
{
    public static ulong Code => AmqpDescriptor.Flow;

    public static Flow Decode(RawFrame frame)
    {
        var flow = AmqpFlow.Decode(frame.Body);
        return new Flow(
            frame.Channel, flow.NextIncomingId, flow.IncomingWindow, flow.NextOutgoingId, flow.Handle, flow.DeliveryCount, flow.LinkCredit, flow.Drain);
    }
}

internal sealed record Transfer(uint Handle, uint? DeliveryId, byte[]? Tag, bool Settled, bool More, byte[] Payload) : IServerFrame<Transfer>
{
    public static ulong Code => AmqpDescriptor.Transfer;

    public static Transfer Decode(RawFrame frame)
    {
        var transfer = AmqpTransfer.Decode(frame.Body, out var payload);
        return new Transfer(
            transfer.Handle,
            transfer.DeliveryId,
            transfer.DeliveryTag.HasValue ? transfer.DeliveryTag.Value.ToArray() : null,
            transfer.Settled ?? false,
            transfer.More,
            payload.ToArray());
    }
}

/// <param name="IsReceiver">Whether the server is the receiver of the deliveries.</param>
/// <param name="First">The first delivery.</param>
/// <param name="Last">The last delivery. The same as the first when the frame has none.</param>
/// <param name="Settled">Whether the server has settled them.</param>
/// <param name="State">The descriptor of the state, or 0.</param>
/// <param name="Error">The error of a rejected delivery.</param>
internal sealed record Disposition(bool IsReceiver, uint First, uint Last, bool Settled, ulong State, Error? Error) : IServerFrame<Disposition>
{
    public static ulong Code => AmqpDescriptor.Disposition;

    public static Disposition Decode(RawFrame frame)
    {
        var disposition = AmqpDisposition.Decode(frame.Body);
        var state = disposition.State.IsEmpty ? 0 : AmqpDescriptor.Peek(disposition.State).Code;
        var error = state == AmqpDescriptor.Rejected ? Error.Decode(AmqpRejected.Decode(disposition.State).Error) : null;
        return new Disposition(disposition.IsReceiver, disposition.First, disposition.Last ?? disposition.First, disposition.Settled, state, error);
    }
}

internal sealed record Detach(ushort Channel, uint Handle, bool Closed, Error? Error) : IServerFrame<Detach>
{
    public static ulong Code => AmqpDescriptor.Detach;

    public static Detach Decode(RawFrame frame)
    {
        var detach = AmqpDetach.Decode(frame.Body);
        return new Detach(frame.Channel, detach.Handle, detach.Closed, Error.Decode(detach.Error));
    }
}

internal sealed record End(ushort Channel, Error? Error) : IServerFrame<End>
{
    public static ulong Code => AmqpDescriptor.End;

    public static End Decode(RawFrame frame) => new(frame.Channel, Error.Decode(AmqpEnd.Decode(frame.Body).Error));
}

internal sealed record Close(Error? Error) : IServerFrame<Close>
{
    public static ulong Code => AmqpDescriptor.Close;

    public static Close Decode(RawFrame frame) => new(Error.Decode(AmqpClose.Decode(frame.Body).Error));
}
