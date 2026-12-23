namespace Route127.Amqp.Server;

/// <summary>
/// Counts the unsettled deliveries of all sessions of one connection in one direction, for the limit of the connection and for
/// the budget of the server.
/// </summary>
/// <remarks>
/// All members need the outbox lock. The budget is told about whole blocks only, as <see cref="BlockCharge"/> explains.
/// </remarks>
internal sealed class UnsettledTotal(SharedConnectionMemory shared)
{
    /// <summary>The highest value of <see cref="Max"/>: four full sessions.</summary>
    public const int HighestMax = 4 * SessionWindow.MaxUnsettledDeliveries;

    /// <summary>
    /// The lowest value of <see cref="Max"/>. A link of the client that has too many is detached, so this is more than the credit
    /// that one link gets. The client can also have this many to settle when <see cref="SharedConnectionMemory"/> is full.
    /// </summary>
    public const int LowestMax = 1024;

    /// <summary>The part of the budget that the deliveries of one connection can use in each direction: one in this number.</summary>
    public const int BudgetShare = 16;

    /// <summary>
    /// The bytes that count for one delivery: an entry of a <see cref="Links.DeliveryTracker"/> has 68, and its table is on
    /// average half as large again as its content.
    /// </summary>
    public const int DeliveryCost = 100;

    /// <summary>
    /// The most deliveries for which the tables of all sessions together keep unused memory, about 1.1 MB. Without this limit,
    /// each of 5,000 sessions could keep a table of its own. docs/architecture.md has the reason for the number.
    /// </summary>
    public const int MaxSparseCapacity = 16 * 1024;

    /// <summary>The number of deliveries that are counted together.</summary>
    public const int BlockSize = 64;

    private readonly BlockCharge _charge = new(shared, BlockSize * DeliveryCost);

    /// <summary>
    /// The most deliveries of the connection in this direction. It depends on the budget, because these deliveries count there but
    /// are never refused. In a small budget, one client that settles nothing would otherwise stop the messages of all others.
    /// </summary>
    public int Max { get; } = (int)Math.Clamp(shared.LimitInBytes / BudgetShare / DeliveryCost, LowestMax, HighestMax);

    public int Count { get; private set; }

    /// <summary>
    /// The size of all tables that are kept although less than a quarter of them is used. <see cref="Links.DeliveryTracker"/>
    /// changes it.
    /// </summary>
    public int SparseCapacity { get; set; }

    /// <summary>
    /// The first of the tables that had no memory to get smaller, although <see cref="SparseCapacity"/> is above its limit. They
    /// are a chain, so that noting one needs no memory. <see cref="Links.DeliveryTracker"/> changes it.
    /// </summary>
    public Links.DeliveryTracker? FirstUntrimmed { get; set; }

    /// <summary>
    /// Whether the connection has as many unsettled deliveries in this direction as it may have on its own.
    /// </summary>
    public bool IsFull => Count >= Max;

    /// <summary>
    /// The same, or whether it has to wait because of what all connections keep together. Only for deliveries to the client,
    /// because they can wait. A client that sends would lose its link because of the others.
    /// </summary>
    public bool IsFullOrMustWait => IsFull || (Count >= LowestMax && shared.IsFull);

    /// <inheritdoc cref="SharedConnectionMemory.AddWaiting"/>
    public void AddWaiting(ConnectionOutbox outbox) => shared.AddWaiting(outbox);

    /// <summary>Adds deliveries, or removes them when the number is negative.</summary>
    public void Change(int deliveries)
    {
        Count += deliveries;
        _charge.Change((long)deliveries * DeliveryCost);
    }
}
