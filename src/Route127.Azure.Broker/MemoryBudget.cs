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
    /// How far messages that leave their first source may go above the limit, in percent of it. Nobody can receive a message that
    /// waits to be forwarded, so messages that need a little more at their destination must not wait for memory that only they can free.
    /// One forward can go further, and so can later hops: see <see cref="TryReserve(long, ForwardingCredit?)"/>.
    /// </summary>
    /// <remarks>More than 110 empties sources no faster, and only uses more memory: see docs/architecture.md.</remarks>
    internal const int ForwardingPercentage = 110;

    private const long NeverLogged = long.MinValue;

    // The library does not read the variable, but most users have the container.
    private const string HowToRaise = "Raise the budget to accept it. The container has the variable ROUTE127_MEMORY_BUDGET_MB for that.";

    private readonly long _resumeBelow;
    private readonly long _forwardingLimit;

    // The most that messages which were forwarded so many times or fewer can hold, by that number. A forward of the next hop can start
    // up to there. The first is the limit, unless accepted messages needed more: see AddGrowth. They only rise while usage is above
    // the limit. Changed under _ceilingLock, and read without it. Whatever raises them changes the usage under the same lock. Otherwise,
    // a forward and growth at the same time could each count what the other one added, or neither of them could.
    private readonly long[] _ceilings = new long[Forwarding.MaxHops];
    private readonly Lock _ceilingLock = new();

    // Set before the usage changes. A release that gets within the limit right after that then waits for the lock, and resets them.
    private volatile bool _hasRaisedCeiling;

    private readonly string _refusal;
    private readonly string _tooLarge;
    private readonly string _neverFits;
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
        ResetCeilings();
        _refusal = string.Create(
            CultureInfo.InvariantCulture,
            $"The broker has used its memory budget of {limitInBytes} bytes. Receive messages to free memory, or raise the budget.");
        _tooLarge = string.Create(
            CultureInfo.InvariantCulture,
            $"The destination needs more memory for the message and its copies than the whole memory budget of {limitInBytes} bytes.");
        _neverFits = string.Create(
            CultureInfo.InvariantCulture,
            $"The message needs more memory than the whole memory budget of {limitInBytes} bytes. {HowToRaise}");
    }

    /// <summary>The limit.</summary>
    public long LimitInBytes { get; }

    /// <summary>
    /// What is in use, with the overhead of storing it. Can be above the limit, because what a client needs to get out of the
    /// situation, such as dead-lettering, is never refused, and because of forwarded messages.
    /// </summary>
    public long UsedInBytes => Interlocked.Read(ref _used);

    /// <summary>Whether more is in use than the limit. <see cref="RoomReturned"/> runs for every hop when that ends.</summary>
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

    /// <summary>The error for a message that needs more than the whole budget, so that trying again is of no use.</summary>
    public BrokerError NeverFits => new(BrokerErrorCode.MessageSizeExceeded, _neverFits);

    /// <summary>
    /// Runs with the number of a hop each time that a forward which was refused could succeed: usage is no longer above the limit or
    /// the ceiling of the hop, or that ceiling is higher now. Can be called under an entity lock, so it must only pass this on to
    /// another thread. Set once, before anything uses the budget.
    /// </summary>
    internal Action<int>? RoomReturned { get; set; }

    /// <summary>Reserves bytes that are about to be stored, or returns false and changes nothing.</summary>
    public bool TryReserve(long bytes) => TryReserve(bytes, null);

    /// <summary>
    /// Reserves bytes for the rest of a message that has started to arrive, or returns false and changes nothing. An earlier refusal
    /// does not stop it. Otherwise, a refused message could stop another one that has room.
    /// </summary>
    public bool TryReserveMore(long bytes)
    {
        var used = UsedInBytes;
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

    /// <summary>Reserves bytes for a message that can be a forwarded one, or returns false and changes nothing.</summary>
    /// <param name="bytes">The bytes.</param>
    /// <param name="credit">
    /// For a forwarded message: what its source gives back once it has left, and what this forward has reserved already. A forward that
    /// needs no more than its source gives back always succeeds, and an earlier refusal stops none. One that needs more succeeds while
    /// everything else is not above the ceiling of its hop, even if it needs as much as the limit: a large message can have a changed
    /// copy for each subscription, and subscriptions that share one give it back only after each has forwarded it. The ceiling of the
    /// first hop is the limit, or more after <see cref="AddGrowth"/>, and that of a later hop is the most that messages with fewer
    /// hops can hold. They can therefore never take the room that it needs. The first hop can also use a little more than the limit.
    /// One that needs more than the limit never succeeds, however little is in use: see <see cref="GetRefusal"/>. Null for anything else.
    /// </param>
    internal bool TryReserve(long bytes, ForwardingCredit? credit)
    {
        // What the whole forward adds in the end, and what of the usage is its own until then.
        var (returned, reserved, shared, hop, _) = credit.GetValueOrDefault();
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

        while (CanReserve(used, bytes, credit))
        {
            // The last hop has no ceiling to raise. Not even a reset sets one below this limit, so a forward within it raises none either.
            // Whether a higher ceiling is high enough is only known under the lock, because another thread can be about to reset it.
            if (credit is not null && hop < _ceilings.Length && used + bytes - returned > _forwardingLimit)
            {
                return TryReserveAndRaise(bytes, credit.GetValueOrDefault());
            }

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
    /// never succeed, so that its source does not wait for it, and for a message that arrived in chunks and can never fit, so that its
    /// client does not try again. Otherwise it is <see cref="Refusal"/>.
    /// </summary>
    /// <param name="bytes">The bytes that were not reserved.</param>
    /// <param name="credit">The credit that was passed with them.</param>
    internal BrokerError GetRefusal(long bytes, ForwardingCredit? credit) =>
        credit is { } forward && IsTooLarge(forward.Reserved + bytes - forward.Returned, forward.Shared)
            ? forward.IsReceived ? NeverFits : new BrokerError(BrokerErrorCode.MessageSizeExceeded, _tooLarge)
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
        if (used - bytes > LimitInBytes)
        {
            OnReleasedAboveLimit(used - bytes, used);
        }
    }

    /// <summary>
    /// Counts bytes whatever the limit is, for messages that were accepted before and now take more memory, for example because each
    /// subscription got a record of its own. Lets forwards of every hop start although they do. Nobody can receive such messages from a
    /// source, so forwarding would otherwise stop for good. Can be called under an entity lock.
    /// </summary>
    /// <remarks>
    /// The ceilings rise by the growth, and not to the usage. That can include what forwards added, and each growth would then let more
    /// of them start.
    /// </remarks>
    /// <param name="bytes">The bytes. Not negative.</param>
    /// <param name="growth">
    /// How much more the messages take in the end: less than the bytes when the caller releases others for them. Can be negative.
    /// </param>
    internal void AddGrowth(long bytes, long growth)
    {
        if (growth <= 0)
        {
            Add(bytes);

            return;
        }

        // Within the limit, every hop can start.
        var used = UsedInBytes;
        while (bytes <= LimitInBytes - used)
        {
            var found = Interlocked.CompareExchange(ref _used, used + bytes, used);
            if (found == used)
            {
                return;
            }

            used = found;
        }

        var raised = 0;
        lock (_ceilingLock)
        {
            _hasRaisedCeiling = true;
            used = Interlocked.Add(ref _used, bytes);
            for (var i = 0; i < _ceilings.Length; i++)
            {
                var room = Math.Min(growth, used - _ceilings[i]);
                if (room > 0)
                {
                    Volatile.Write(ref _ceilings[i], _ceilings[i] + room);

                    // Each one is at least as high as the one before, so these are the first ones.
                    raised = i + 1;
                }
            }
        }

        // A forward does not take the lock to read a ceiling, so it can have been refused since the memory was added.
        for (var hop = 1; hop <= raised; hop++)
        {
            RoomReturned?.Invoke(hop);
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

    /// <summary>Returns the usage up to which a forward can start, however much it needs.</summary>
    private long GetCeiling(int hop) => Volatile.Read(ref _ceilings[hop - 1]);

    /// <summary>Whether bytes fit, for anything that no earlier refusal stops and that is not too large.</summary>
    private bool CanReserve(long used, long bytes, in ForwardingCredit? credit)
    {
        if (credit is not { } forward)
        {
            return bytes <= LimitInBytes - used;
        }

        // Later hops need no margin: their ceiling is never below that of the first one.
        var others = used - forward.Reserved;

        return forward.Reserved + bytes - forward.Returned <= _forwardingLimit - others || others <= GetCeiling(forward.Hop);
    }

    /// <summary>
    /// Reserves bytes for a forward, or returns false. Messages with its number of hops can then hold as much as is in use without what
    /// its source gives back, so this raises the ceilings of later hops to that.
    /// </summary>
    private bool TryReserveAndRaise(long bytes, ForwardingCredit credit)
    {
        var hop = credit.Hop;
        lock (_ceilingLock)
        {
            // Releases and other reservations do not take the lock.
            _hasRaisedCeiling = true;
            var used = UsedInBytes;
            while (true)
            {
                if (!CanReserve(used, bytes, credit))
                {
                    return false;
                }

                var found = Interlocked.CompareExchange(ref _used, used + bytes, used);
                if (found == used)
                {
                    break;
                }

                used = found;
            }

            // Each one is at least as high as the one before. Waking the others for no change would let them wake each other.
            var ceiling = used + bytes - credit.Returned;
            if (ceiling <= _ceilings[hop])
            {
                return true;
            }

            for (var i = hop; i < _ceilings.Length; i++)
            {
                Volatile.Write(ref _ceilings[i], Math.Max(ceiling, _ceilings[i]));
            }
        }

        // One of them can have been refused between the reservation and this.
        for (var next = hop + 1; next <= _ceilings.Length; next++)
        {
            RoomReturned?.Invoke(next);
        }

        return true;
    }

    private void ResetCeilings()
    {
        _ceilings.AsSpan().Fill(_forwardingLimit);
        _ceilings[0] = LimitInBytes;
        _hasRaisedCeiling = false;
    }

    /// <summary>Tells the forwarders which can go on, after usage went down from more than the limit.</summary>
    private void OnReleasedAboveLimit(long before, long used)
    {
        for (var hop = 1; hop <= _ceilings.Length; hop++)
        {
            // Within the limit, all of them can go on. Another thread can reset a ceiling at this moment, and none may miss that.
            var ceiling = GetCeiling(hop);
            if (used <= LimitInBytes || (used <= ceiling && before > ceiling))
            {
                RoomReturned?.Invoke(hop);
            }
        }

        if (used <= LimitInBytes && _hasRaisedCeiling)
        {
            lock (_ceilingLock)
            {
                // Others can have used more since. A ceiling that is reset then could be below what they hold. A forward that reserves
                // after this check raises it again, once it gets the lock.
                if (UsedInBytes <= LimitInBytes)
                {
                    ResetCeilings();
                }
            }
        }
    }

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
            try
            {
                QueueLog(this);
            }
            catch (OutOfMemoryException)
            {
                // The caller can be in the middle of a release. A later change of the state asks again.
                Interlocked.Exchange(ref _isLogQueued, 0);
            }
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
