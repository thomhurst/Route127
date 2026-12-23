using System.Globalization;

namespace Route127.Azure.Broker;

/// <summary>
/// The memory that the entities of one broker may hold for clients. Whatever stores something reserves its bytes first, and
/// releases the same number when it lets go.
/// </summary>
/// <remarks>
/// Any thread can use it without a lock. Once a reservation has failed, all of them fail until usage is below 90% of the limit.
/// Otherwise, sends would succeed and fail in turns at the limit, and each failure makes a client wait for seconds.
/// </remarks>
public sealed class MemoryBudget
{
    /// <summary>The part of the limit below which reservations succeed again, in percent. Provisional.</summary>
    private const int ResumePercentage = 90;

    private readonly long _resumeBelow;
    private readonly string _refusal;
    private long _used;
    private long _refusals;
    private volatile bool _isFull;

    /// <summary>Creates a budget that nothing uses.</summary>
    /// <param name="limitInBytes">The limit, or <see cref="long.MaxValue"/> for none.</param>
    /// <exception cref="ArgumentOutOfRangeException">The limit is not positive.</exception>
    public MemoryBudget(long limitInBytes)
        : this(limitInBytes, ResumePercentage)
    {
    }

    /// <summary>Creates a budget with another percentage, for tests.</summary>
    internal MemoryBudget(long limitInBytes, int resumePercentage)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limitInBytes);
        LimitInBytes = limitInBytes;
        _resumeBelow = (long)((Int128)limitInBytes * resumePercentage / 100);
        _refusal = string.Create(
            CultureInfo.InvariantCulture,
            $"The broker has used its memory budget of {limitInBytes} bytes. Receive messages to free memory, or raise the budget.");
    }

    /// <summary>The limit.</summary>
    public long LimitInBytes { get; }

    /// <summary>
    /// What is in use, with the overhead of storing it. Can be above the limit, because what a client needs to get out of the
    /// situation, such as dead-lettering, is never refused.
    /// </summary>
    public long UsedInBytes => Interlocked.Read(ref _used);

    /// <summary>The number of operations that were refused so far.</summary>
    public long RefusalCount => Interlocked.Read(ref _refusals);

    /// <summary>The error for an operation that was refused.</summary>
    internal BrokerError Refusal => new(BrokerErrorCode.ServerBusy, _refusal);

    /// <summary>Reserves bytes that are about to be stored, or returns false and reserves nothing.</summary>
    internal bool TryReserve(long bytes)
    {
        var used = UsedInBytes;
        if (!IsFullAt(used))
        {
            while (bytes <= LimitInBytes - used)
            {
                var found = Interlocked.CompareExchange(ref _used, used + bytes, used);
                if (found == used)
                {
                    return true;
                }

                used = found;
            }

            _isFull = true;
        }

        Interlocked.Increment(ref _refusals);

        return false;
    }

    /// <summary>
    /// Returns whether something can be created whose own size is not counted, such as an entity. Counts a refusal otherwise.
    /// </summary>
    internal bool HasRoom()
    {
        var used = UsedInBytes;
        if (used < LimitInBytes && !IsFullAt(used))
        {
            return true;
        }

        // Like a reservation that fails, because usage can reach the limit without one.
        _isFull = true;
        Interlocked.Increment(ref _refusals);

        return false;
    }

    /// <summary>Counts bytes whatever the limit is.</summary>
    internal void Add(long bytes) => Interlocked.Add(ref _used, bytes);

    internal void Release(long bytes) => Interlocked.Add(ref _used, -bytes);

    private bool IsFullAt(long used)
    {
        if (_isFull && used < _resumeBelow)
        {
            _isFull = false;
        }

        return _isFull;
    }
}
