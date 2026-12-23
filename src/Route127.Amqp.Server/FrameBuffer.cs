using System.Buffers;
using System.Buffers.Binary;
using Route127.Memory;
using Route127.Buffers;

namespace Route127.Amqp.Server;

/// <summary>Collects encoded frames in one pooled array. It holds no array while it is empty. Not thread-safe.</summary>
/// <param name="rent">Rents an array. It is a parameter only so that tests can make it fail.</param>
internal sealed class FrameBuffer(Func<int, byte[]> rent) : IBufferWriter<byte>
{
    private const int MinSize = 512;

    private byte[] _array = [];

    public FrameBuffer()
        : this(static size => ArrayPool<byte>.Shared.Rent(size))
    {
    }

    public int Length { get; private set; }

    public void Advance(int count) => Length += count;

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        EnsureRoom(sizeHint);
        return _array.AsMemory(Length);
    }

    public Span<byte> GetSpan(int sizeHint = 0)
    {
        EnsureRoom(sizeHint);
        return _array.AsSpan(Length);
    }

    /// <summary>Adds bytes that are not a frame, such as a protocol header.</summary>
    public void AppendBytes(ReadOnlySpan<byte> bytes) => this.Write(bytes);

    /// <summary>Adds a frame. Returns false, without any effect, when it would be larger than the limit.</summary>
    public bool TryAppend<T>(FrameType type, ushort channel, scoped in T performative, int maxFrameSize)
        where T : IAmqpPerformative, allows ref struct
    {
        var start = Length;
        var isComplete = false;
        GetSpan(FrameReader.HeaderSize);
        Advance(FrameReader.HeaderSize);
        var writer = new AmqpWriter(this);
        try
        {
            performative.WriteTo(ref writer);
            writer.Flush();
            isComplete = Length - start <= maxFrameSize;
        }
        finally
        {
            writer.Dispose();
            if (!isComplete)
            {
                Length = start;
            }
        }

        if (isComplete)
        {
            WriteHeader(_array.AsSpan(start), Length - start, type, channel);
        }

        return isComplete;
    }

    /// <summary>Removes what was added after the given length.</summary>
    public void Truncate(int length) => Length = length;

    /// <summary>Removes the content. The caller returns the array to the shared pool after use.</summary>
    public ArraySegment<byte> Take()
    {
        var content = new ArraySegment<byte>(_array, 0, Length);
        _array = [];
        Length = 0;
        return content;
    }

    public static void WriteHeader(Span<byte> destination, int size, FrameType type, ushort channel)
    {
        BinaryPrimitives.WriteInt32BigEndian(destination, size);
        destination[4] = FrameReader.HeaderSize / 4;
        destination[5] = (byte)type;
        BinaryPrimitives.WriteUInt16BigEndian(destination[6..], channel);
    }

    private void EnsureRoom(int sizeHint)
    {
        var required = checked(Length + Math.Max(sizeHint, 1));
        if (required <= _array.Length)
        {
            return;
        }

        AllocationFaults.BeforeAllocation();

        // A message of several frames is collected here, so this can be as large as a message.
        var larger = ContentAllocator.TryTwice(
            Math.Max(MinSize, Math.Max(required, (int)Math.Min(2L * _array.Length, Array.MaxLength))), rent);
        _array.AsSpan(0, Length).CopyTo(larger);
        if (_array.Length > 0)
        {
            ArrayPool<byte>.Shared.Return(_array);
        }

        _array = larger;
    }
}
