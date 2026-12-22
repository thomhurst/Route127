using System.Buffers.Binary;

namespace Route127.Bench.Load;

/// <summary>Builds and reads message bodies: the number of the run, the number of the message, and filler.</summary>
internal sealed class MessageBody
{
    public const int MinimumBytes = 24;

    private readonly Guid _run = Guid.NewGuid();
    private readonly byte[] _template;

    public MessageBody(int bytes)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(bytes, MinimumBytes);
        _template = new byte[bytes];
        Random.Shared.NextBytes(_template);
        _run.TryWriteBytes(_template);
    }

    public byte[] Create(long sequence)
    {
        var body = _template.AsSpan().ToArray();
        BinaryPrimitives.WriteInt64LittleEndian(body.AsSpan(16), sequence);
        return body;
    }

    /// <summary>Returns false for a message that another run left behind.</summary>
    public bool TryReadSequence(ReadOnlySpan<byte> body, out long sequence)
    {
        sequence = 0;
        if (body.Length < MinimumBytes || new Guid(body[..16]) != _run)
        {
            return false;
        }

        sequence = BinaryPrimitives.ReadInt64LittleEndian(body[16..]);
        return true;
    }
}
