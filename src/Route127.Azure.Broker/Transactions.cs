namespace Route127.Azure.Broker;

/// <summary>The transactions of one broker. Implemented by the broker and called by the protocol layer.</summary>
/// <remarks>
/// Every member is thread-safe and does not block. A transaction lock comes before entity locks in the lock order, so do not
/// call a member while holding an entity or outbox lock.
/// </remarks>
public interface ITransactionManager
{
    /// <summary>
    /// Starts a transaction. The error is <see cref="BrokerErrorCode.QuotaExceeded"/> when the owner has too many active ones.
    /// </summary>
    /// <remarks>
    /// Called on any thread, normally the read loop of a connection. Do not call it at the same time as <see cref="RollbackAll"/> for
    /// the same owner, or later: nothing would then roll back the transaction when its owner has ended.
    /// </remarks>
    /// <param name="owner">
    /// The object that the transaction belongs to, compared by reference. The protocol layer passes the object that describes
    /// the connection.
    /// </param>
    BrokerResult<IBrokerTransaction> Begin(object owner);

    /// <summary>
    /// Finds an active transaction. The error is <see cref="BrokerErrorCode.TransactionTimeout"/> when it took too long, and
    /// <see cref="BrokerErrorCode.TransactionUnknown"/> when it has ended in another way, belongs to another owner or never existed.
    /// </summary>
    /// <remarks>
    /// Called on any thread, normally the read loop of a connection. Does not keep the span. A time-out is remembered for a limited
    /// time, and only for a limited number of transactions of an owner.
    /// </remarks>
    BrokerResult<IBrokerTransaction> Find(object owner, ReadOnlySpan<byte> id);

    /// <summary>Ends a transaction. The commit applies all of its operations, or none when it returns an error.</summary>
    /// <remarks>
    /// Called on any thread. Takes the locks of all entities in the transaction, in ascending internal id, and can deliver
    /// messages before it returns.
    /// </remarks>
    /// <param name="transaction">The transaction.</param>
    /// <param name="fail">True to roll back, false to commit.</param>
    BrokerError Discharge(IBrokerTransaction transaction, bool fail);

    /// <summary>
    /// Makes sure that a transaction cannot commit, because a settlement that the client made in it was not applied. A commit then rolls back and
    /// returns <see cref="BrokerErrorCode.TransactionRolledBack"/>. Does nothing when the transaction has ended.
    /// </summary>
    /// <remarks>Called on any thread. The transaction stays active and takes further operations. Its time starts, if it has not.</remarks>
    /// <param name="transaction">The transaction.</param>
    void RefuseCommit(IBrokerTransaction transaction);

    /// <summary>Rolls back every active transaction of an owner. Does nothing when there is none.</summary>
    /// <remarks>Called on any thread when the owner ends.</remarks>
    void RollbackAll(object owner);
}

/// <summary>One transaction, which can cover several entities. Pass it to each operation that belongs to it.</summary>
/// <remarks>Thread-safe.</remarks>
public interface IBrokerTransaction
{
    /// <summary>The id that the client uses. Constant and never modified, so any thread can read it.</summary>
    ReadOnlyMemory<byte> Id { get; }
}
