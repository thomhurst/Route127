using Route127.Amqp.Server;

namespace Route127.Testing;

/// <summary>A budget with a limit that a test can change. It has none at first.</summary>
public sealed class FakeMemoryBudget : IMemoryBudget
{
    private readonly Recording<MemoryLimit> _refusals = new();
    private long _limit = long.MaxValue;
    private long _used;
    private int _calls;

    public long Limit
    {
        get => Interlocked.Read(ref _limit);
        set => Interlocked.Exchange(ref _limit, value);
    }

    public long LimitInBytes => Limit;

    public long Used => Interlocked.Read(ref _used);

    /// <summary>The number of calls that reserved, added or released bytes.</summary>
    public int Calls => Volatile.Read(ref _calls);

    public IReadOnlyList<MemoryLimit> Refusals => _refusals.ToSnapshot();

    public bool TryReserve(long bytes)
    {
        Interlocked.Increment(ref _calls);
        if (Interlocked.Add(ref _used, bytes) <= Limit)
        {
            return true;
        }

        Interlocked.Add(ref _used, -bytes);
        return false;
    }

    public bool TryReserveMore(long bytes) => TryReserve(bytes);

    public void Add(long bytes)
    {
        Interlocked.Increment(ref _calls);
        Interlocked.Add(ref _used, bytes);
    }

    public void Release(long bytes)
    {
        Interlocked.Increment(ref _calls);
        Interlocked.Add(ref _used, -bytes);
    }

    public AmqpErrorInfo Refuse(MemoryLimit limit)
    {
        _refusals.Add(limit);

        return new AmqpErrorInfo("test:busy", limit.ToString());
    }
}
