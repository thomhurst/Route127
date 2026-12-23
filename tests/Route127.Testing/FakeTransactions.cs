using Route127.Azure.Broker;

namespace Route127.Testing;

/// <summary>How a transaction ended.</summary>
public sealed record RecordedDischarge(IBrokerTransaction Transaction, bool Fail);

/// <summary>Tracks which transactions are active. It does not apply or undo operations.</summary>
public sealed class FakeTransactionManager : ITransactionManager
{
    private readonly Lock _lock = new();
    private readonly List<FakeBrokerTransaction> _active = [];
    private readonly List<FakeBrokerTransaction> _timedOut = [];
    private readonly List<RecordedDischarge> _discharges = [];

    /// <summary>When set to a failure, <see cref="Begin"/> returns it and starts nothing.</summary>
    public BrokerError BeginError { get; set; }

    /// <summary>When set to a failure, a commit returns it and is recorded as a rollback.</summary>
    public BrokerError CommitError { get; set; }

    public IReadOnlyList<IBrokerTransaction> Active
    {
        get { lock (_lock) { return [.. _active]; } }
    }

    /// <summary>The transactions that ended, including those that <see cref="RollbackAll"/> rolled back.</summary>
    public IReadOnlyList<RecordedDischarge> Discharges
    {
        get { lock (_lock) { return [.. _discharges]; } }
    }

    public BrokerResult<IBrokerTransaction> Begin(object owner)
    {
        if (!BeginError.IsSuccess)
        {
            return new BrokerResult<IBrokerTransaction>(BeginError, null);
        }

        var transaction = new FakeBrokerTransaction(owner);
        lock (_lock)
        {
            _active.Add(transaction);
        }

        return new BrokerResult<IBrokerTransaction>(default, transaction);
    }

    /// <summary>Rolls back an active transaction as if it had taken too long.</summary>
    public void TimeOut(IBrokerTransaction transaction)
    {
        lock (_lock)
        {
            if (transaction is FakeBrokerTransaction known && _active.Remove(known))
            {
                _timedOut.Add(known);
                _discharges.Add(new RecordedDischarge(transaction, Fail: true));
            }
        }
    }

    public BrokerResult<IBrokerTransaction> Find(object owner, ReadOnlySpan<byte> id)
    {
        lock (_lock)
        {
            if (Find(_active, owner, id) is { } active)
            {
                return new BrokerResult<IBrokerTransaction>(default, active);
            }

            return new BrokerResult<IBrokerTransaction>(
                new BrokerError(
                    Find(_timedOut, owner, id) is null ? BrokerErrorCode.TransactionUnknown : BrokerErrorCode.TransactionTimeout),
                null);
        }
    }

    public BrokerError Discharge(IBrokerTransaction transaction, bool fail)
    {
        lock (_lock)
        {
            if (transaction is not FakeBrokerTransaction known || !_active.Remove(known))
            {
                return new BrokerError(BrokerErrorCode.TransactionUnknown);
            }

            var error = fail ? default
                : known.IsCommitRefused ? new BrokerError(BrokerErrorCode.TransactionRolledBack)
                : CommitError;
            _discharges.Add(new RecordedDischarge(transaction, fail || !error.IsSuccess));

            return error;
        }
    }

    public void RefuseCommit(IBrokerTransaction transaction)
    {
        lock (_lock)
        {
            if (transaction is FakeBrokerTransaction known && _active.Contains(known))
            {
                known.IsCommitRefused = true;
            }
        }
    }

    public void RollbackAll(object owner)
    {
        lock (_lock)
        {
            foreach (var transaction in _active.Where(transaction => ReferenceEquals(transaction.Owner, owner)).ToArray())
            {
                _active.Remove(transaction);
                _discharges.Add(new RecordedDischarge(transaction, Fail: true));
            }
        }
    }

    private static FakeBrokerTransaction? Find(List<FakeBrokerTransaction> transactions, object owner, ReadOnlySpan<byte> id)
    {
        foreach (var candidate in transactions)
        {
            if (ReferenceEquals(candidate.Owner, owner) && candidate.Id.Span.SequenceEqual(id))
            {
                return candidate;
            }
        }

        return null;
    }
}

/// <summary>A transaction of a <see cref="FakeTransactionManager"/>.</summary>
public sealed class FakeBrokerTransaction(object owner) : IBrokerTransaction
{
    public object Owner { get; } = owner;

    /// <summary>Whether <see cref="ITransactionManager.RefuseCommit"/> was called for it.</summary>
    public bool IsCommitRefused { get; internal set; }

    public ReadOnlyMemory<byte> Id { get; } = Guid.NewGuid().ToByteArray();
}
