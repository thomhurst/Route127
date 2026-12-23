using Microsoft.Extensions.Logging;

namespace Route127.Azure.Broker;

/// <summary>The active transactions of one broker, by the owner that they belong to.</summary>
/// <remarks>
/// Neither the lock of an owner nor <see cref="_lock"/> is held while another lock is taken, so both can be taken under the lock of a
/// transaction.
/// </remarks>
internal sealed class TransactionManager : ITransactionManager
{
    /// <summary>How long the id of a transaction that took too long is remembered. Our own choice.</summary>
    internal static readonly TimeSpan RememberedTime = TimeSpan.FromMinutes(5);

    /// <summary>The most ids that are remembered for one owner. The oldest is then forgotten. Our own choice.</summary>
    internal const int MaxRememberedIds = 1_000;

    /// <summary>
    /// The most active transactions of one owner. Our own choice. A transaction without operations has no time limit, so nothing else
    /// ends it while its owner lives. This is a number and not a part of the <see cref="MemoryBudget"/>, because a client must be able to
    /// complete messages in a transaction when the budget is used.
    /// </summary>
    internal const int MaxActive = 5_000;

    private const string LostSettlement = "The transaction was rolled back. A message that was settled in it could not be settled.";

    private readonly System.Collections.Concurrent.ConcurrentDictionary<object, Transactions> _owners =
        new(concurrencyLevel: 1, capacity: 1, ReferenceEqualityComparer.Instance);

    private readonly TimeProvider _clock;
    private readonly LockTimer _timer;

    // Guards the two fields below and the request of the timer.
    private readonly Lock _lock = new();

    // The transactions that have an operation, the one that ends first at the start. Every use of a transaction also compares the
    // time, so the timer may be late.
    private LinkedItems<BrokerTransaction, BrokerTransaction.Watched> _watched;
    private bool _isClosed;

    /// <summary>Creates a manager without transactions.</summary>
    /// <param name="clock">The broker clock.</param>
    /// <param name="logger">Learns when the timer has no memory. Must not throw.</param>
    public TransactionManager(TimeProvider clock, ILogger? logger = null)
    {
        _clock = clock;
        _timer = new LockTimer(clock, EndDue, logger);
    }

    /// <summary>The number of active transactions, and of those whose time runs, for tests.</summary>
    internal (int Active, int Watched) Counts
    {
        get
        {
            var active = _owners.Values.Sum(transactions => transactions.Count);
            var watched = 0;
            lock (_lock)
            {
                for (var item = _watched.First; item is not null; item = BrokerTransaction.Watched.Of(item).Next)
                {
                    watched++;
                }
            }

            return (active, watched);
        }
    }

    public BrokerResult<IBrokerTransaction> Begin(object owner)
    {
        ArgumentNullException.ThrowIfNull(owner);
        var transaction = new BrokerTransaction(this, owner);
        if (!_owners.GetOrAdd(owner, static _ => new Transactions()).TryAdd(transaction))
        {
            return new BrokerResult<IBrokerTransaction>(
                new BrokerError(
                    BrokerErrorCode.QuotaExceeded,
                    $"The maximum number of '{MaxActive}' active transactions per connection has been reached."),
                null);
        }

        if (Volatile.Read(ref _isClosed))
        {
            // Close may have looked at the owners before this one was there, and no timer would end the transaction.
            RollbackAll(owner);
        }

        return new BrokerResult<IBrokerTransaction>(default, transaction);
    }

    public BrokerResult<IBrokerTransaction> Find(object owner, ReadOnlySpan<byte> id)
    {
        ArgumentNullException.ThrowIfNull(owner);
        var now = GetNow();
        if (id.Length != 16 || !_owners.TryGetValue(owner, out var transactions))
        {
            return new BrokerResult<IBrokerTransaction>(new BrokerError(BrokerErrorCode.TransactionUnknown), null);
        }

        var error = transactions.Find(new Guid(id), now, out var found);
        if (found is not null && found.TryTimeOut(now))
        {
            EndTimedOut(found, now);
            error = new BrokerError(BrokerErrorCode.TransactionTimeout);
        }

        return new BrokerResult<IBrokerTransaction>(error, error.IsSuccess ? found : null);
    }

    public BrokerError Discharge(IBrokerTransaction transaction, bool fail)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        if (transaction is not BrokerTransaction known || !known.IsFrom(this))
        {
            return new BrokerError(BrokerErrorCode.TransactionUnknown);
        }

        var now = GetNow();
        var error = known.TryEnd(now, out var isTimedOut);
        if (isTimedOut)
        {
            EndTimedOut(known, now);
        }

        if (!error.IsSuccess)
        {
            return error;
        }

        Remove(known);
        if (!fail && !known.IsCommitRefused)
        {
            return known.Commit(_clock);
        }

        known.Rollback(now);

        return fail ? default : new BrokerError(BrokerErrorCode.TransactionRolledBack, LostSettlement);
    }

    public void RefuseCommit(IBrokerTransaction transaction)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        if (transaction is BrokerTransaction known && known.IsFrom(this))
        {
            known.RefuseCommit(GetNow());
            UpdateTimer();
        }
    }

    public void RollbackAll(object owner)
    {
        ArgumentNullException.ThrowIfNull(owner);
        if (!_owners.TryRemove(owner, out var transactions))
        {
            return;
        }

        var now = GetNow();
        foreach (var transaction in transactions.Clear())
        {
            if (transaction.TryEnd(now, out var isTimedOut).IsSuccess || isTimedOut)
            {
                Unwatch(transaction);
                transaction.Rollback(now);
            }
        }
    }

    /// <summary>
    /// Rolls back every transaction and turns the timer off for good. Called without any broker lock, after the owners have ended.
    /// </summary>
    public void Close()
    {
        lock (_lock)
        {
            _isClosed = true;
        }

        foreach (var owner in _owners.Keys)
        {
            RollbackAll(owner);
        }

        lock (_lock)
        {
            _timer.Request(LockTimer.Never);
        }

        UpdateTimer();
    }

    /// <summary>
    /// Starts to watch the time of a transaction. Called under its lock, and followed by <see cref="UpdateTimer"/>.
    /// </summary>
    internal void Watch(BrokerTransaction transaction)
    {
        lock (_lock)
        {
            if (_isClosed)
            {
                return;
            }

            // Nearly always the end. An operation reads the time before it gets here, so others can have passed it, and the clock
            // can be set back.
            BrokerTransaction? next = null;
            for (var last = _watched.Last;
                last is not null && last.DeadlineTicks > transaction.DeadlineTicks;
                last = BrokerTransaction.Watched.Of(last).Previous)
            {
                next = last;
            }

            _watched.InsertBefore(next, transaction);
            if (transaction.DeadlineTicks < _timer.RequestedTicks)
            {
                _timer.Request(transaction.DeadlineTicks);
            }
        }
    }

    /// <summary>Passes a change to the timer. Called without any broker lock.</summary>
    internal void UpdateTimer() => _timer.Apply();

    /// <summary>
    /// Forgets a transaction that has just timed out, except for its id, and rolls it back. Called without any broker lock.
    /// </summary>
    internal void EndTimedOut(BrokerTransaction transaction, long now)
    {
        if (_owners.TryGetValue(transaction.Owner, out var transactions))
        {
            transactions.Remember(transaction.Key, now);
        }

        Remove(transaction);
        transaction.Rollback(now);
    }

    private long GetNow() => _clock.GetUtcNow().UtcTicks;

    private void Remove(BrokerTransaction transaction)
    {
        if (_owners.TryGetValue(transaction.Owner, out var transactions))
        {
            transactions.Remove(transaction.Key);
        }

        Unwatch(transaction);
    }

    /// <summary>
    /// Stops watching a transaction that has ended. Leaves the timer as it is, so that it is not set again for each transaction. It
    /// rings once more at most, and then stays off until the next one.
    /// </summary>
    private void Unwatch(BrokerTransaction transaction)
    {
        lock (_lock)
        {
            if (transaction.IsWatched)
            {
                _watched.Remove(transaction);
            }
        }
    }

    /// <summary>Rolls back every transaction whose time is over. The callback of the timer.</summary>
    private void EndDue()
    {
        var now = GetNow();
        while (TakeDue(now, out var transaction))
        {
            if (transaction!.TryTimeOut(now))
            {
                EndTimedOut(transaction, now);
            }
        }

        UpdateTimer();
    }

    private bool TakeDue(long now, out BrokerTransaction? due)
    {
        lock (_lock)
        {
            due = _watched.First;
            if (due is not null && due.DeadlineTicks <= now)
            {
                _watched.Remove(due);

                return true;
            }

            _timer.Request(_isClosed ? LockTimer.Never : due?.DeadlineTicks ?? LockTimer.Never);

            return false;
        }
    }

    /// <summary>The transactions of one owner.</summary>
    private sealed class Transactions
    {
        private readonly Lock _lock = new();
        private readonly Dictionary<Guid, BrokerTransaction> _active = [];

        // The ids of the transactions that took too long, the oldest first. Null until there is one.
        private OrderedDictionary<Guid, long>? _timedOut;

        public int Count
        {
            get { lock (_lock) { return _active.Count; } }
        }

        /// <summary>Adds a transaction, or returns false when the owner has as many as it can have.</summary>
        public bool TryAdd(BrokerTransaction transaction)
        {
            lock (_lock)
            {
                if (_active.Count >= MaxActive)
                {
                    return false;
                }

                _active.Add(transaction.Key, transaction);

                return true;
            }
        }

        public BrokerError Find(Guid key, long now, out BrokerTransaction? transaction)
        {
            lock (_lock)
            {
                if (_active.TryGetValue(key, out transaction))
                {
                    return default;
                }

                return new BrokerError(
                    _timedOut is not null && _timedOut.TryGetValue(key, out var endedAt) && now - endedAt < RememberedTime.Ticks
                        ? BrokerErrorCode.TransactionTimeout
                        : BrokerErrorCode.TransactionUnknown);
            }
        }

        public void Remove(Guid key)
        {
            lock (_lock)
            {
                _active.Remove(key);
            }
        }

        public void Remember(Guid key, long now)
        {
            lock (_lock)
            {
                _timedOut ??= [];
                while (_timedOut.Count > 0
                    && (_timedOut.Count >= MaxRememberedIds || now - _timedOut.GetAt(0).Value >= RememberedTime.Ticks))
                {
                    _timedOut.RemoveAt(0);
                }

                _timedOut[key] = now;
            }
        }

        public BrokerTransaction[] Clear()
        {
            lock (_lock)
            {
                BrokerTransaction[] transactions = [.. _active.Values];
                _active.Clear();

                return transactions;
            }
        }
    }
}
