namespace Route127.Amqp.Server;

/// <summary>
/// Counts the unsettled deliveries and the partly received messages of all connections together, and passes them on to the
/// budget of the server. Without a limit for the sum, a few clients at the limits of their connections could fill the budget.
/// </summary>
/// <remarks>
/// <para>
/// When the total is used, a connection can still keep a small amount, so that a client that settles as usual can go on.
/// <see cref="UnsettledTotal.LowestMax"/> and <see cref="ConnectionMemory.LowestMaxPartialBytes"/> are these amounts. The total
/// can therefore be exceeded by that much for each connection.
/// </para>
/// <para>
/// Thread-safe. The lock guards only the list of waiting connections. It can be taken under an outbox lock, and no other lock is
/// taken while it is held.
/// </para>
/// </remarks>
internal sealed class SharedConnectionMemory(IMemoryBudget budget) : IMemoryBudget, IThreadPoolWorkItem
{
    /// <summary>The part of the budget that the connections can use together: one in this number.</summary>
    public const int BudgetShare = 4;

    private readonly Lock _lock = new();
    private HashSet<ConnectionOutbox> _waiting = [];
    private int _hasWaiting;
    private long _bytes;

    /// <summary>The bytes from which on a connection can keep only the small amount.</summary>
    public long MaxBytes { get; } = budget.LimitInBytes / BudgetShare;

    /// <summary>Whether the connections keep as much as they can together.</summary>
    public bool IsFull => Interlocked.Read(ref _bytes) >= MaxBytes;

    /// <summary>The number of connections that wait for others. For tests.</summary>
    internal int WaitingCount
    {
        get
        {
            lock (_lock)
            {
                return _waiting.Count;
            }
        }
    }

    /// <inheritdoc/>
    public long LimitInBytes => budget.LimitInBytes;

    /// <inheritdoc/>
    public bool TryReserve(long bytes)
    {
        if (!budget.TryReserve(bytes))
        {
            return false;
        }

        Interlocked.Add(ref _bytes, bytes);
        return true;
    }

    /// <inheritdoc/>
    public void Add(long bytes)
    {
        Interlocked.Add(ref _bytes, bytes);
        budget.Add(bytes);
    }

    /// <inheritdoc/>
    public void Release(long bytes)
    {
        budget.Release(bytes);
        var left = Interlocked.Add(ref _bytes, -bytes);
        if (left < MaxBytes && left + bytes >= MaxBytes && Volatile.Read(ref _hasWaiting) != 0)
        {
            // The caller can hold the lock of an outbox.
            ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
        }
    }

    /// <inheritdoc/>
    public AmqpErrorInfo Refuse(MemoryLimit limit) => budget.Refuse(limit);

    /// <summary>
    /// Has a connection woken the next time that the total is no longer used. The caller checks the total again afterwards, because
    /// it can have changed before this call.
    /// </summary>
    public void AddWaiting(ConnectionOutbox outbox)
    {
        lock (_lock)
        {
            _waiting.Add(outbox);

            // A full fence, so that either the caller sees the new total, or Release sees this.
            Interlocked.Exchange(ref _hasWaiting, 1);
        }
    }

    /// <summary>Forgets a connection that has ended.</summary>
    public void RemoveWaiting(ConnectionOutbox outbox)
    {
        lock (_lock)
        {
            _waiting.Remove(outbox);
        }
    }

    /// <summary>Wakes the connections that wait now. One that has to wait again comes back for the next time.</summary>
    void IThreadPoolWorkItem.Execute()
    {
        HashSet<ConnectionOutbox> woken;
        lock (_lock)
        {
            woken = _waiting;
            _waiting = [];
            Interlocked.Exchange(ref _hasWaiting, 0);
        }

        foreach (var outbox in woken)
        {
            outbox.OnOthersMadeRoom();
        }
    }
}
