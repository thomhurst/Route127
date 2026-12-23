using System.Text;
using Route127.Amqp;
using Route127.Amqp.ProtocolTests;
using Route127.Amqp.Tests;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Frames of the transaction tests, whose bytes are compared.</summary>
internal static class ExactFrames
{
    /// <summary>An attach whose target is the transaction coordinator.</summary>
    public static byte[] AttachCoordinator(uint handle, ushort channel = 0) => Frames.Encode(
        new AmqpAttach
        {
            Name = "coordinator"u8,
            Handle = handle,
            Source = Frames.Source("client"),
            Target = [0x00, 0x53, 0x30, 0x45],
            InitialDeliveryCount = 0,
        },
        channel);

    /// <summary>
    /// A disposition with the ids and the state in hexadecimal. The fields are role, first, last, settled, state and batchable
    /// (AMQP 1.0 part 2, section 2.7.6). The engine always writes the last id.
    /// </summary>
    public static string DispositionOf(string deliveryId, string state, bool isReceiver = true) =>
        $"00 53 15 {List8($"{(isReceiver ? "41" : "42")} {deliveryId} {deliveryId} 41 {state} 42", 6)}";

    /// <summary>A rejected outcome. An error has a condition, a description and an info (AMQP 1.0 part 2, section 2.8.14).</summary>
    public static string Rejected(string condition, string description)
    {
        var error = $"a3 {condition.Length:x2} {Wire.Hex(Encoding.ASCII.GetBytes(condition))} a1 {description.Length:x2} {Wire.Hex(Encoding.ASCII.GetBytes(description))} 40";
        return $"00 53 25 {List8($"00 53 1d {List8(error, 3)}", 1)}";
    }

    /// <summary>A transactional-state with an id and an outcome (AMQP 1.0 part 4, section 4.5.8).</summary>
    public static string InTransaction(string id, string outcome) => $"00 53 34 {List8($"a0 10 {id} {outcome}", 2)}";

    public static string List8(string fields, int count) => $"c0 {Wire.Bytes(fields).Length + 1:x2} {count:x2} {fields}";

    /// <summary>Returns the condition of a rejected outcome in a disposition, or null.</summary>
    public static string? ReadError(byte[] frame) =>
        ReadRejected(frame) is { IsEmpty: false } error ? Encoding.ASCII.GetString(AmqpError.Decode(error).Condition) : null;

    /// <summary>Returns the encoded error of a rejected outcome, inside of a transactional-state or not, or empty.</summary>
    public static ReadOnlySpan<byte> ReadRejected(byte[] frame)
    {
        var state = AmqpDisposition.Decode(frame).State;
        if (AmqpDescriptor.Peek(state).Code == AmqpDescriptor.TransactionalState)
        {
            state = AmqpTransactionalState.Decode(state).Outcome;
        }

        return AmqpDescriptor.Peek(state).Code == AmqpDescriptor.Rejected ? AmqpRejected.Decode(state).Error : default;
    }

    /// <summary>Reads the next disposition, and returns the frame without its header.</summary>
    public static async Task<byte[]> ReadDispositionAsync(this ProtocolClient client) =>
        (await client.ExpectAsync<RawBody<DispositionCode>>()).Bytes;
}

/// <summary>The kind of a frame.</summary>
internal interface IFrameCode
{
    static abstract ulong Code { get; }
}

internal sealed class AttachCode : IFrameCode
{
    public static ulong Code => AmqpDescriptor.Attach;
}

internal sealed class DispositionCode : IFrameCode
{
    public static ulong Code => AmqpDescriptor.Disposition;
}

/// <summary>A frame as it arrived, without its header.</summary>
internal sealed record RawBody<T>(byte[] Bytes) : IServerFrame<RawBody<T>>
    where T : IFrameCode
{
    public static ulong Code => T.Code;

    public static RawBody<T> Decode(RawFrame frame) => new(frame.Body);
}
