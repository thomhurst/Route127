using System.Buffers;
using System.Collections.Concurrent;
using Microsoft.AspNetCore.Connections;

namespace Route127.Azure;

/// <summary>
/// The buffers between the sockets and the connections. They are larger than the 4 KB of Kestrel, because Kestrel receives at
/// most one buffer at a time, and does so in two system calls. A batch of 100 KB would need more than 50.
/// </summary>
/// <remarks>
/// Thread-safe. Keeps a few buffers for the next use and leaves the others to the garbage collector, so a load peak does not stay
/// in memory. An idle connection has no buffer, because Kestrel rents one only when there is something to receive.
/// docs/performance.md has the measurements.
/// </remarks>
internal sealed class TransportMemoryPool : MemoryPool<byte>
{
    /// <summary>The size of every buffer.</summary>
    public const int BlockSize = 16 * 1024;

    /// <summary>The most unused buffers that the pool keeps. Kestrel has a pool for each processor, up to 16.</summary>
    public const int MaxUnused = 16;

    private readonly ConcurrentQueue<Block> _unused = new();

    // Counted before a block is added and after it is taken, so it is never too low.
    private int _unusedCount;

    /// <inheritdoc/>
    public override int MaxBufferSize => BlockSize;

    /// <summary>The number of buffers that wait for the next use. Visible for tests.</summary>
    internal int UnusedCount => Volatile.Read(ref _unusedCount);

    /// <summary>Returns a buffer of <see cref="BlockSize"/>, whatever smaller size is asked for.</summary>
    public override IMemoryOwner<byte> Rent(int minBufferSize = -1)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(minBufferSize, BlockSize);
        if (!_unused.TryDequeue(out var block))
        {
            return new Block(this);
        }

        Interlocked.Decrement(ref _unusedCount);
        return block;
    }

    /// <inheritdoc/>
    /// <remarks>A connection can still return a buffer after this. It is then kept until the pool itself is collected.</remarks>
    protected override void Dispose(bool disposing)
    {
        while (_unused.TryDequeue(out _))
        {
            Interlocked.Decrement(ref _unusedCount);
        }
    }

    private void Return(Block block)
    {
        if (Interlocked.Increment(ref _unusedCount) <= MaxUnused)
        {
            _unused.Enqueue(block);
        }
        else
        {
            Interlocked.Decrement(ref _unusedCount);
        }
    }

    /// <summary>One buffer. Pinned for life, because the socket would otherwise pin it for each call.</summary>
    private sealed class Block(TransportMemoryPool pool) : IMemoryOwner<byte>
    {
        public Memory<byte> Memory { get; } = GC.AllocateUninitializedArray<byte>(BlockSize, pinned: true);

        public void Dispose() => pool.Return(this);
    }
}

/// <summary>Makes Kestrel use <see cref="TransportMemoryPool"/>.</summary>
internal sealed class TransportMemoryPoolFactory : IMemoryPoolFactory<byte>
{
    private readonly ConcurrentQueue<TransportMemoryPool> _pools = new();

    /// <summary>The pools that Kestrel has asked for. Visible for tests.</summary>
    internal IEnumerable<TransportMemoryPool> Pools => _pools;

    /// <inheritdoc/>
    public MemoryPool<byte> Create(MemoryPoolOptions? options = null)
    {
        var pool = new TransportMemoryPool();
        _pools.Enqueue(pool);
        return pool;
    }
}
