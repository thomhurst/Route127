namespace Route127.Amqp.Server;

/// <summary>
/// Counts bytes that change often, and tells the budget of the server about whole blocks only, because all connections share its
/// counter. The budget is therefore wrong by less than one block, and exact when nothing is left.
/// </summary>
/// <remarks>Not thread-safe: the owner guards it with its lock.</remarks>
/// <param name="budget">The budget of the server.</param>
/// <param name="blockSize">The size of a block in bytes.</param>
internal sealed class BlockCharge(IMemoryBudget budget, int blockSize)
{
    private long _bytes;
    private long _charged;

    /// <summary>Adds bytes, or removes them when the number is negative.</summary>
    public void Change(long bytes)
    {
        _bytes += bytes;
        if (Math.Abs(_bytes - _charged) < blockSize)
        {
            return;
        }

        var charge = _bytes / blockSize * blockSize;
        var difference = charge - _charged;
        _charged = charge;
        if (difference > 0)
        {
            // Never refused: receiving and settling is how a client frees memory.
            budget.Add(difference);
        }
        else
        {
            budget.Release(-difference);
        }
    }

    /// <summary>Removes everything.</summary>
    public void Clear() => Change(-_bytes);
}
