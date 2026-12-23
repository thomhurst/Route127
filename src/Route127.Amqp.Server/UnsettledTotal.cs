namespace Route127.Amqp.Server;

/// <summary>
/// Counts the unsettled deliveries of all sessions of one connection in one direction, for the limit of the connection and for
/// the budget of the server.
/// </summary>
/// <remarks>
/// All members need the outbox lock. The budget is told about whole blocks only, because all connections share its counter. It is
/// therefore wrong by less than one block, and exact when no delivery is left.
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

    /// <summary>The number of deliveries that are counted together.</summary>
    public const int BlockSize = 64;

    private int _charged;

    public int Count { get; private set; }

    /// <summary>Whether the connection may have no more unsettled deliveries in this direction.</summary>
    public bool IsFull => Count >= Max;

    /// <summary>Adds deliveries, or removes them when the number is negative.</summary>
    public void Change(int deliveries)
    {
        Count += deliveries;
        if (Math.Abs(Count - _charged) < BlockSize)
        {
            return;
        }

        var charge = Count / BlockSize * BlockSize;
        var bytes = (long)(charge - _charged) * DeliveryCost;
        _charged = charge;
        if (bytes > 0)
        {
            // Never refused: receiving and settling is how a client frees memory.
            budget.Add(bytes);
        }
        else
        {
            budget.Release(-bytes);
        }
    }
}
