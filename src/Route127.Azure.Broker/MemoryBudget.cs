using System.Globalization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Route127.Logging;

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
    /// <summary>The part of the limit below which reservations succeed again, in percent.</summary>
    /// <remarks>
    /// With a lower one, a full budget refuses sends for longer than the SDKs try again, so more of them fail. A higher one refuses more
    /// sends, because less fits before the budget is full again. docs/architecture.md has the numbers.
    /// </remarks>
    internal const int ResumePercentage = 90;

    /// <summary>
    /// How far forwarded messages may go above the limit, in percent of it. Nobody can receive a message that waits to be
    /// forwarded, so without this, such messages could fill the budget and then wait forever for memory that only they can free.
    /// One forward can go further, see <see cref="TryReserve(long, ForwardingCredit?)"/>.
    /// </summary>
    /// <remarks>
    /// With 105, a source could still get stuck in a small budget. More than 110 empties sources no faster, and only uses more memory.
    /// Many sources together can use up any margin: see docs/architecture.md.
    /// </remarks>
    internal const int ForwardingPercentage = 110;

    private const long NeverLogged = long.MinValue;

    private readonly long _resumeBelow;
    private readonly long _forwardingLimit;
    private readonly string _refusal;
    private readonly string _tooLarge;
    private long _used;
    private long _refusals;
    private volatile bool _isFull;

    // Held only to log a change, by the thread pool.
    private readonly Lock _logLock = new();
    private volatile bool _isLoggedAsFull;

    // The time of the last warning that the budget is used. Not a LogLimit, because each refusal reads it without a lock.
    private long _fullLoggedAt = NeverLogged;

    // The time of the last refusal that asked for that warning.
    private long _refusedAt = NeverLogged;
    private int _isLogQueued;
    private long _unloggedTimesFull;

    /// <summary>Creates a budget that nothing uses.</summary>
    /// <param name="limitInBytes">The limit, or <see cref="long.MaxValue"/> for none.</param>
    /// <exception cref="ArgumentOutOfRangeException">The limit is not positive.</exception>
    public MemoryBudget(long limitInBytes)
        : this(limitInBytes, ResumePercentage)
    {
    }

    /// <summary>Creates a budget with other percentages, for tests.</summary>
    internal MemoryBudget(long limitInBytes, int resumePercentage, int forwardingPercentage = ForwardingPercentage)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limitInBytes);
        LimitInBytes = limitInBytes;
        _resumeBelow = (long)((Int128)limitInBytes * resumePercentage / 100);
        _forwardingLimit = (long)Int128.Min(long.MaxValue, (Int128)limitInBytes * forwardingPercentage / 100);
        _refusal = string.Create(
            CultureInfo.InvariantCulture,
            $"The broker has used its memory budget of {limitInBytes} bytes. Receive messages to free memory, or raise the budget.");
        _tooLarge = string.Create(
            CultureInfo.InvariantCulture,
            $"The destination needs more memory for the message and its copies than the whole memory budget of {limitInBytes} bytes.");
    }

    /// <summary>The limit.</summary>
    public long LimitInBytes { get; }

    /// <summary>
    /// What is in use, with the overhead of storing it. Can be above the limit, because what a client needs to get out of the
    /// situation, such as dead-lettering, is never refused, and because of forwarded messages.
    /// </summary>
    public long UsedInBytes => Interlocked.Read(ref _used);

    /// <summary>Whether more is in use than the limit. <see cref="RoomReturned"/> runs when that ends.</summary>
    internal bool IsAboveLimit => UsedInBytes > LimitInBytes;

    /// <summary>The number of operations that were refused so far.</summary>
    public long RefusalCount => Interlocked.Read(ref _refusals);

    /// <summary>Gives memory back when enough was released, or null when the host does not want that.</summary>
    internal MemoryTrimmer? Trimmer { get; set; }

    /// <summary>Gets a warning when the budget is used, and when there is room again. Must not throw.</summary>
    internal ILogger Logger { get; init; } = NullLogger.Instance;

    /// <summary>The connection clock, for the limit of the warnings.</summary>
    internal TimeProvider ConnectionClock { get; init; } = TimeProvider.System;

    /// <summary>Has <see cref="LogState"/> called on another thread. Tests pass their own.</summary>
    internal Action<MemoryBudget> QueueLog { get; init; } =
        static budget => ThreadPool.UnsafeQueueUserWorkItem(static item => item.LogState(), budget, preferLocal: false);

    /// <summary>The error for an operation that has to be refused.</summary>
    public BrokerError Refusal => new(BrokerErrorCode.ServerBusy, _refusal);

    /// <summary>
    /// Runs each time that usage is no longer above the limit. Can be called under an entity lock, so it must only pass this on to
    /// another thread. Set once, before anything uses the budget.
    /// </summary>
    internal Action? RoomReturned { get; set; }

    /// <summary>Reserves bytes that are about to be stored, or returns false and changes nothing.</summary>
    public bool TryReserve(long bytes) => TryReserve(bytes, null);

    /// <summary>Reserves bytes for a message that can be a forwarded one, or returns false and changes nothing.</summary>
    /// <param name="bytes">The bytes.</param>
    /// <param name="credit">
    /// For a forwarded message: what its source gives back once it has left, and what this forward has reserved already. A forward that
    /// needs no more than its source gives back always succeeds. One that needs more can use a little more than the limit, and an
    /// earlier refusal does not stop it. While everything else is not above the limit, it can even need as much as the limit: a large
    /// message can have a changed copy for each subscription, and subscriptions that share one give it back only after each has
    /// forwarded it. Usage therefore stays below twice the limit and one message. One that needs more than the limit never succeeds,
    /// however little is in use: see <see cref="GetRefusal"/>. Null for anything else.
    /// </param>
    internal bool TryReserve(long bytes, ForwardingCredit? credit)
    {
        // What the whole forward adds in the end, and what of the usage is its own until then.
        var (returned, reserved, shared) = credit.GetValueOrDefault();
        var needed = reserved + bytes - returned;
        if (credit is not null && needed <= 0)
        {
            Add(bytes);

            return true;
        }

        var used = UsedInBytes;
        if (credit is null ? IsFullAt(used) : IsTooLarge(needed, shared))
        {
            return false;
        }

        var limit = credit is null ? LimitInBytes : _forwardingLimit;
        while (needed <= limit - (used - reserved) || (credit is not null && used - reserved <= LimitInBytes))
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
    /// Returns the error for a reservation that failed. It is <see cref="BrokerErrorCode.MessageSizeExceeded"/> for a forward that can
    /// never succeed, so that its source does not wait for it, and otherwise <see cref="Refusal"/>.
    /// </summary>
    /// <param name="bytes">The bytes that were not reserved.</param>
    /// <param name="credit">The credit that was passed with them.</param>
    internal BrokerError GetRefusal(long bytes, ForwardingCredit? credit) =>
        credit is { } forward && IsTooLarge(forward.Reserved + bytes - forward.Returned, forward.Shared)
            ? new BrokerError(BrokerErrorCode.MessageSizeExceeded, _tooLarge)
            : Refusal;

    /// <summary>
    /// Counts an operation that ends with this error, and refuses others until usage is below 90%. Does nothing unless the error
    /// is <see cref="BrokerErrorCode.ServerBusy"/>. Called without a lock, once for each operation, when it no longer tries again.
    /// </summary>
    public void RecordRefusal(BrokerErrorCode code)
    {
        if (code == BrokerErrorCode.ServerBusy)
        {
            CountRefusal();
            LogRefusal();
        }
    }

    /// <summary>
    /// The part of <see cref="RecordRefusal"/> that can be called under a lock. Followed by <see cref="LogRefusal"/> after the lock.
    /// </summary>
    internal void CountRefusal()
    {
        if (!_isFull)
        {
            Interlocked.Increment(ref _unloggedTimesFull);
            _isFull = true;
        }

        Interlocked.Increment(ref _refusals);
    }

    /// <summary>Logs that the budget is used, unless that was logged. Does nothing when it is not used. Called without a lock.</summary>
    internal void LogRefusal()
    {
        // Also for a later refusal than the first. Otherwise, a budget that stays full after the warning was kept back would never be
        // logged. Every refusal gets here in that time, so it must not cost more than reading the clock.
        if (!_isFull || _isLoggedAsFull)
        {
            return;
        }

        // Not read by LogState. The clock of a test can run its timers inside this call, and while another thread is in there, a test
        // that advances the clock would go on before they have rung.
        var now = ConnectionClock.GetTimestamp();
        if (!IsFullLogKeptBack(now))
        {
            Volatile.Write(ref _refusedAt, now);
            RequestLog();
        }
    }

    /// <summary>
    /// Returns whether something can be created whose own size is not counted, such as an entity. Counts a refusal otherwise, which
    /// the caller passes to <see cref="LogRefusal"/>. Can be called under a lock.
    /// </summary>
    internal bool HasRoom()
    {
        var used = UsedInBytes;
        if (used < LimitInBytes && !IsFullAt(used))
        {
            return true;
        }

        // Usage can reach the limit without a refusal.
        CountRefusal();

        return false;
    }

    /// <summary>Counts bytes whatever the limit is. A negative number releases them.</summary>
    public void Add(long bytes)
    {
        var used = Interlocked.Add(ref _used, bytes);
        if (bytes >= 0)
        {
            return;
        }

        // Without this, the warning that there is room again would wait for the next send.
        IsFullAt(used);
        Trimmer?.OnReleased(used - bytes, used);
        if (used <= LimitInBytes && used - bytes > LimitInBytes)
        {
            RoomReturned?.Invoke();
        }
    }

    /// <summary>Gives back bytes that were reserved or added.</summary>
    public void Release(long bytes) => Add(-bytes);

    /// <summary>Notes that a message was sent or delivered. Called also under a lock.</summary>
    internal void RecordTraffic() => Trimmer?.RecordTraffic();

    /// <summary>
    /// Whether a forward adds more than the limit. The answer does not depend on what else is in use. A payload that others still hold
    /// does not count against it. Otherwise, two sources that share one could wait for each other forever.
    /// </summary>
    private bool IsTooLarge(long needed, long shared) => needed - shared > LimitInBytes;

    private bool IsFullAt(long used)
    {
        if (_isFull && used < _resumeBelow)
        {
            _isFull = false;
            RequestLog();
        }

        return _isFull;
    }

    /// <summary>Has the state logged on another thread, because the caller can hold an entity lock.</summary>
    private void RequestLog()
    {
        if (Interlocked.Exchange(ref _isLogQueued, 1) == 0)
        {
            QueueLog(this);
        }
    }

    /// <summary>Returns whether a full budget was logged less than <see cref="LogLimit.Interval"/> before a time.</summary>
    private bool IsFullLogKeptBack(long now)
    {
        var loggedAt = Volatile.Read(ref _fullLoggedAt);

        return loggedAt != NeverLogged && ConnectionClock.GetElapsedTime(loggedAt, now) < LogLimit.Interval;
    }

    /// <summary>
    /// Logs the state, unless it is the one that was logged last. Several quick changes therefore give one event or none. Clients can
    /// fill and empty a small budget again and again, so a full one is logged at most once in <see cref="LogLimit.Interval"/>. That
    /// there is room again is logged only after a full one was. Does not read the clock.
    /// </summary>
    internal void LogState()
    {
        lock (_logLock)
        {
            // Cleared before the state is read, so that a later change queues another call.
            Interlocked.Exchange(ref _isLogQueued, 0);
            var isFull = _isFull;
            if (isFull == _isLoggedAsFull)
            {
                return;
            }

            if (isFull)
            {
                // The refusal that filled the budget may not have got to its log yet. It then queues another call.
                var refusedAt = Volatile.Read(ref _refusedAt);
                if (refusedAt == NeverLogged || IsFullLogKeptBack(refusedAt))
                {
                    return;
                }

                // Before the state below, so that no refusal sees a budget that is neither logged nor kept back.
                Volatile.Write(ref _fullLoggedAt, refusedAt);
            }

            _isLoggedAsFull = isFull;
            if (isFull)
            {
                // Without this time.
                var others = Math.Max(0, Interlocked.Exchange(ref _unloggedTimesFull, 0) - 1);
                BrokerLog.MemoryBudgetReached(Logger, LimitInBytes, _resumeBelow, others);
            }
            else
            {
                BrokerLog.MemoryBudgetCleared(Logger, _resumeBelow);
            }
        }
    }
}
