using System.Diagnostics.CodeAnalysis;
using Route127.Azure.Broker;

namespace Route127.Testing;

/// <summary>How a transaction ended.</summary>
public sealed record RecordedDischarge(IBrokerTransaction Transaction, bool Fail);

/// <summary>Tracks which transactions are active. It does not apply or undo operations.</summary>
public sealed class FakeTransactionManager : ITransactionManager
{
    private readonly Lock _lock = new();
    private readonly List<FakeBrokerTransaction> _active = [];
    private readonly List<RecordedDischarge> _discharges = [];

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

    public IBrokerTransaction Begin(object owner)
    {
        var transaction = new FakeBrokerTransaction(owner);
        lock (_lock)
        {
            _active.Add(transaction);
        }

        return transaction;
    }

    public bool TryGet(object owner, ReadOnlySpan<byte> id, [NotNullWhen(true)] out IBrokerTransaction? transaction)
    {
        lock (_lock)
        {
            foreach (var candidate in _active)
            {
                if (ReferenceEquals(candidate.Owner, owner) && candidate.Id.Span.SequenceEqual(id))
                {
                    transaction = candidate;
                    return true;
                }
            }
        }

        transaction = null;
        return false;
    }

    public BrokerError Discharge(IBrokerTransaction transaction, bool fail)
    {
        lock (_lock)
        {
            if (transaction is not FakeBrokerTransaction known || !_active.Remove(known))
            {
                return new BrokerError(BrokerErrorCode.TransactionUnknown);
            }

            var error = fail ? default : CommitError;
            _discharges.Add(new RecordedDischarge(transaction, fail || !error.IsSuccess));

            return error;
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
}

/// <summary>A transaction of a <see cref="FakeTransactionManager"/>.</summary>
public sealed class FakeBrokerTransaction(object owner) : IBrokerTransaction
{
    public object Owner { get; } = owner;

    public ReadOnlyMemory<byte> Id { get; } = Guid.NewGuid().ToByteArray();
}
