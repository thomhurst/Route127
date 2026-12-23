namespace Route127.Amqp.Server;

/// <summary>
/// Counts the unsettled deliveries of all sessions of one connection in one direction, for the limit of the connection and for
/// the budget of the server.
/// </summary>
/// <remarks>
/// All members need the outbox lock. The budget is told about whole blocks only, as <see cref="BlockCharge"/> explains.
/// </remarks>
internal sealed class UnsettledTotal(IMemoryBudget budget)
{
    /// <summary>The most deliveries of a connection in one direction: four full sessions. Provisional.</summary>
    public const int Max = 4 * SessionWindow.MaxUnsettledDeliveries;

    /// <summary>
    /// The bytes that count for one delivery: an entry of a <see cref="Links.DeliveryTracker"/> has 68, and its table is on
    /// average half as large again as its content.
    /// </summary>
    public const int DeliveryCost = 100;

    /// <summary>
    /// The most deliveries for which the tables of all sessions together keep unused memory, about 1.1 MB. Without this limit,
    /// each of 5,000 sessions could keep a table of its own. Provisional.
    /// </summary>
    public const int MaxSparseCapacity = 16 * 1024;

    /// <summary>The number of deliveries that are counted together.</summary>
    public const int BlockSize = 64;

    private readonly BlockCharge _charge = new(budget, BlockSize * DeliveryCost);

    public int Count { get; private set; }

    /// <summary>
    /// The size of all tables that are kept although less than a quarter of them is used. <see cref="Links.DeliveryTracker"/>
    /// changes it.
    /// </summary>
    public int SparseCapacity { get; set; }

    /// <summary>Whether the connection may have no more unsettled deliveries in this direction.</summary>
    public bool IsFull => Count >= Max;

    /// <summary>Adds deliveries, or removes them when the number is negative.</summary>
    public void Change(int deliveries)
    {
        Count += deliveries;
        _charge.Change((long)deliveries * DeliveryCost);
    }
}
