using System.Text;

namespace Route127.Amqp.Server.Tests;

internal sealed record BeginFields(ushort? RemoteChannel, uint NextOutgoingId, uint IncomingWindow, uint OutgoingWindow, uint HandleMax);

internal sealed record FlowFields(
    uint? NextIncomingId, uint IncomingWindow, uint NextOutgoingId, uint OutgoingWindow, uint? Handle, uint? DeliveryCount, uint? LinkCredit, bool Drain, bool Echo);

internal sealed record TransferFields(uint Handle, uint? DeliveryId, string? Tag, uint? MessageFormat, bool? Settled, bool More, byte[] Payload);

/// <summary>A frame that the server sent.</summary>
internal sealed record ReceivedFrame(FrameType Type, ushort Channel, byte[] Body)
{
    public int Size => 8 + Body.Length;

    /// <summary>The descriptor of the performative, or 0 for an empty frame.</summary>
    public ulong Code => Body.Length == 0 ? 0 : AmqpDescriptor.Peek(Body).Code;

    /// <summary>The condition of the error in an end, close or detach frame, or null.</summary>
    public string? Condition => Decode(static error => error.IsEmpty ? null : Encoding.ASCII.GetString(AmqpError.Decode(error).Condition));

    /// <summary>The text of that error, or null.</summary>
    public string? Description => Decode(static error =>
        !error.IsEmpty && AmqpError.Decode(error).Description is { HasValue: true } text ? Encoding.UTF8.GetString(text.Value) : null);

    public BeginFields Begin()
    {
        var begin = AmqpBegin.Decode(Body);
        return new BeginFields(begin.RemoteChannel, begin.NextOutgoingId, begin.IncomingWindow, begin.OutgoingWindow, begin.HandleMax);
    }

    public FlowFields Flow()
    {
        var flow = AmqpFlow.Decode(Body);
        return new FlowFields(
            flow.NextIncomingId, flow.IncomingWindow, flow.NextOutgoingId, flow.OutgoingWindow, flow.Handle, flow.DeliveryCount, flow.LinkCredit, flow.Drain, flow.Echo);
    }

    public TransferFields Transfer()
    {
        var transfer = AmqpTransfer.Decode(Body, out var payload);
        return new TransferFields(
            transfer.Handle,
            transfer.DeliveryId,
            transfer.DeliveryTag.HasValue ? Encoding.ASCII.GetString(transfer.DeliveryTag.Value) : null,
            transfer.MessageFormat,
            transfer.Settled,
            transfer.More,
            payload.ToArray());
    }

    private delegate string? ReadError(ReadOnlySpan<byte> error);

    private string? Decode(ReadError read) => Code switch
    {
        AmqpDescriptor.End => read(AmqpEnd.Decode(Body).Error),
        AmqpDescriptor.Close => read(AmqpClose.Decode(Body).Error),
        AmqpDescriptor.Detach => read(AmqpDetach.Decode(Body).Error),
        var code => throw new InvalidOperationException($"The frame 0x{code:x} has no error."),
    };
}
