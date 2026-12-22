using System.Diagnostics.CodeAnalysis;

namespace Route127.Azure.Broker;

/// <summary>The transactions of one broker. Implemented by the broker and called by the protocol layer.</summary>
/// <remarks>
/// Every member is thread-safe and does not block. A transaction lock comes before entity locks in the lock order, so do not
/// call a member while holding an entity or outbox lock.
/// </remarks>
public interface ITransactionManager
{
    /// <summary>Starts a transaction.</summary>
    /// <remarks>Called on any thread, normally the read loop of a connection.</remarks>
    /// <param name="owner">
    /// The object that the transaction belongs to, compared by reference. The protocol layer passes the object that describes
    /// the connection.
    /// </param>
    IBrokerTransaction Begin(object owner);

    /// <summary>Finds an active transaction. An owner never finds a transaction of another one.</summary>
    /// <remarks>Called on any thread, normally the read loop of a connection. Does not keep the span.</remarks>
    bool TryGet(object owner, ReadOnlySpan<byte> id, [NotNullWhen(true)] out IBrokerTransaction? transaction);

    /// <summary>Ends a transaction. The commit applies all of its operations, or none when it returns an error.</summary>
    /// <remarks>
    /// Called on any thread. Takes the locks of all entities in the transaction, in ascending internal id, and can deliver
    /// messages before it returns.
    /// </remarks>
    /// <param name="transaction">The transaction.</param>
    /// <param name="fail">True to roll back, false to commit.</param>
    BrokerError Discharge(IBrokerTransaction transaction, bool fail);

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
