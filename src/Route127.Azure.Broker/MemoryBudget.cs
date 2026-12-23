using System.Globalization;

namespace Route127.Azure.Broker;

/// <summary>
/// The memory that the entities and connections of one broker may hold for clients. Whatever stores something reserves its bytes
/// first, and releases the same number when it lets go.
/// </summary>
/// <remarks>
/// Any thread can use it without a lock. Once an operation was refused, all reservations fail until usage is below 90% of the
/// limit. Otherwise, sends would succeed and fail in turns at the limit, and each failure makes a client wait for seconds.
/// A reservation that fails is not a refusal yet: a send can still succeed without it, when it finds out that its message is a
/// duplicate. Whoever returns the error to a client calls <see cref="RecordRefusal"/>.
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

    /// <summary>Gives memory back when enough was released, or null when the host does not want that.</summary>
    internal MemoryTrimmer? Trimmer { get; set; }

    /// <summary>The error for an operation that has to be refused.</summary>
    public BrokerError Refusal => new(BrokerErrorCode.ServerBusy, _refusal);

    /// <summary>Reserves bytes that are about to be stored, or returns false and changes nothing.</summary>
    public bool TryReserve(long bytes)
    {
        var used = UsedInBytes;
        if (IsFullAt(used))
        {
            return false;
        }

        while (bytes <= LimitInBytes - used)
        {
            var found = Interlocked.CompareExchange(ref _used, used + bytes, used);
            if (found == used)
            {
                return true;
            }

            used = found;
        }

        return false;
    }

    /// <summary>
    /// Counts an operation that ends with this error, and refuses others until usage is below 90%. Does nothing unless the error
    /// is <see cref="BrokerErrorCode.ServerBusy"/>. Called once for each operation, when it no longer tries again.
    /// </summary>
    public void RecordRefusal(BrokerErrorCode code)
    {
        if (code == BrokerErrorCode.ServerBusy)
        {
            _isFull = true;
            Interlocked.Increment(ref _refusals);
        }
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

        // Usage can reach the limit without a refusal.
        RecordRefusal(BrokerErrorCode.ServerBusy);

        return false;
    }

    /// <summary>Counts bytes whatever the limit is. A negative number releases them.</summary>
    public void Add(long bytes)
    {
        var used = Interlocked.Add(ref _used, bytes);
        if (bytes < 0)
        {
            Trimmer?.OnReleased(used - bytes, used);
        }
    }

    /// <summary>Gives back bytes that were reserved or added.</summary>
    public void Release(long bytes) => Add(-bytes);

    /// <summary>Notes that a message was sent or delivered. Called also under a lock.</summary>
    internal void RecordTraffic() => Trimmer?.RecordTraffic();

    private bool IsFullAt(long used)
    {
        if (_isFull && used < _resumeBelow)
        {
            _isFull = false;
        }

        return _isFull;
    }
}
