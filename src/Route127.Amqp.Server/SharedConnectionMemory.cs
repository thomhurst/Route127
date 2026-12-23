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
/// <param name="budget">The budget of the server.</param>
/// <param name="queue">Runs an item on another thread, or returns false. Null for the thread pool. Tests pass their own.</param>
internal sealed class SharedConnectionMemory(IMemoryBudget budget, Func<IThreadPoolWorkItem, bool>? queue = null)
    : IMemoryBudget, IThreadPoolWorkItem
{
    /// <summary>The part of the budget that the connections can use together: one in this number.</summary>
    public const int BudgetShare = 4;

    private readonly Lock _lock = new();
    private readonly Func<IThreadPoolWorkItem, bool> _queue = queue ?? (static item => WorkQueue.TryQueue(item, preferLocal: false));

    // The waiting connections are a chain through their outboxes, the one that has waited longest first. So neither waiting nor
    // waking needs memory, of which there may be none left.
    private ConnectionOutbox? _first;
    private ConnectionOutbox? _last;
    private int _waitingCount;
    private int _hasWaiting;

    // Whether the connections could not be woken. The next release or timer of a connection then tries it again.
    private volatile bool _isWakeLost;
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
                return _waitingCount;
            }
        }
    }

    /// <summary>
    /// The partly received messages that are too large for the limit of a connection. Not in this total, because one of them would
    /// otherwise make all connections keep only the small amount.
    /// </summary>
    public LargeMessages LargeMessages { get; } = new(budget);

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
    public bool TryReserveMore(long bytes)
    {
        if (!budget.TryReserveMore(bytes))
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
        Forget(bytes);
    }

    /// <summary>Removes bytes from this total only. The budget still counts them, for whoever takes them over.</summary>
    public void Forget(long bytes)
    {
        var left = Interlocked.Add(ref _bytes, -bytes);
        if (left < MaxBytes && (left + bytes >= MaxBytes || _isWakeLost))
        {
            WakeWaiting();
        }
    }

    /// <summary>
    /// Wakes the waiting connections when there was no memory for that before. The timer of each connection calls it, because there
    /// may be no other release.
    /// </summary>
    public void RetryLostWake()
    {
        if (_isWakeLost && !IsFull)
        {
            WakeWaiting();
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
            if (!outbox.IsInWaitingList)
            {
                outbox.IsInWaitingList = true;
                outbox.PreviousWaiting = _last;
                if (_last is null)
                {
                    _first = outbox;
                }
                else
                {
                    _last.NextWaiting = outbox;
                }

                _last = outbox;
                _waitingCount++;
            }

            // A full fence, so that either the caller sees the new total, or Release sees this.
            Interlocked.Exchange(ref _hasWaiting, 1);
        }
    }

    /// <summary>Forgets a connection that has ended.</summary>
    public void RemoveWaiting(ConnectionOutbox outbox)
    {
        lock (_lock)
        {
            if (outbox.IsInWaitingList)
            {
                Unlink(outbox);
            }
        }
    }

    /// <summary>Wakes the connections that wait now. One that has to wait again comes back for the next time.</summary>
    void IThreadPoolWorkItem.Execute()
    {
        int count;
        lock (_lock)
        {
            count = _waitingCount;
            Interlocked.Exchange(ref _hasWaiting, 0);
        }

        // One that comes back is at the end, so this does not reach it.
        for (; count > 0; count--)
        {
            ConnectionOutbox outbox;
            lock (_lock)
            {
                if (_first is null)
                {
                    return;
                }

                outbox = _first;
                Unlink(outbox);
            }

            outbox.OnOthersMadeRoom();
        }
    }

    private void WakeWaiting()
    {
        if (Volatile.Read(ref _hasWaiting) != 0)
        {
            // The caller can hold the lock of an outbox.
            _isWakeLost = false;
            if (!_queue(this))
            {
                _isWakeLost = true;
            }
        }
    }

    private void Unlink(ConnectionOutbox outbox)
    {
        if (outbox.PreviousWaiting is { } previous)
        {
            previous.NextWaiting = outbox.NextWaiting;
        }
        else
        {
            _first = outbox.NextWaiting;
        }

        if (outbox.NextWaiting is { } next)
        {
            next.PreviousWaiting = outbox.PreviousWaiting;
        }
        else
        {
            _last = outbox.PreviousWaiting;
        }

        outbox.PreviousWaiting = outbox.NextWaiting = null;
        outbox.IsInWaitingList = false;
        _waitingCount--;
    }
}
