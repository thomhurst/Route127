using System.Diagnostics.CodeAnalysis;

namespace Route127.Azure.Broker;

/// <summary>
/// Knows no transaction, so every use of one is refused. https://github.com/thomhurst/Route127/issues/34 replaces it.
/// </summary>
/// <remarks>
/// <see cref="ITransactionManager.Begin"/> has no way to return an error, so the refusal comes with the first use. Nothing is
/// accepted before that: sends and <see cref="Discharge"/> give <see cref="BrokerErrorCode.NotSupported"/>.
/// </remarks>
internal sealed class UnsupportedTransactions : ITransactionManager
{
    /// <summary>
    /// Returns a transaction that <see cref="TryGet"/> does not find, <see cref="Discharge"/> refuses and no entity accepts.
    /// </summary>
    public IBrokerTransaction Begin(object owner) => new UnknownTransaction(Guid.NewGuid().ToByteArray());

    public bool TryGet(object owner, ReadOnlySpan<byte> id, [NotNullWhen(true)] out IBrokerTransaction? transaction)
    {
        transaction = null;
        return false;
    }

    public BrokerError Discharge(IBrokerTransaction transaction, bool fail) =>
        new(BrokerErrorCode.NotSupported, "Transactions are not supported yet.");

    public void RollbackAll(object owner)
    {
    }

    private sealed class UnknownTransaction(byte[] id) : IBrokerTransaction
    {
        public ReadOnlyMemory<byte> Id { get; } = id;
    }
}
