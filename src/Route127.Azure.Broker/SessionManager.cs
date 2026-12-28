using Microsoft.Extensions.Logging;

namespace Route127.Azure.Broker;

/// <summary>
/// The sessions of a queue or subscription that requires them. Shares the lock of its entity, which calls the members that say
/// so while it holds that lock.
/// </summary>
/// <param name="entity">The entity.</param>
/// <param name="ends">
/// The ends of the session locks, with the timer for all locks of the entity. A message of a session has no lock of its own there.
/// </param>
/// <param name="connectionClock">The clock for the time that a caller waits.</param>
/// <param name="size">Counts what the sessions hold.</param>
/// <param name="logger">Learns when there is no memory. Must not throw.</param>
internal sealed partial class SessionManager(
    MessageEntity entity, LockTracker ends, TimeProvider connectionClock, EntitySize size, ILogger logger) : ISessionManager
{
    /// <summary>The largest number of characters in a session id.</summary>
    /// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas</remarks>
    public const int MaxIdLength = 128;

    /// <summary>The most callers that can wait for a session at the same time. The next one is refused as server busy.</summary>
    /// <remarks>
    /// The quota for concurrent receive requests on an entity:
    /// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas.
    /// </remarks>
    internal const int MaxWaiters = 5000;

    /// <summary>
    /// The most sessions that can be locked at the same time. A caller that waits counts as well, because it can get a lock at any
    /// time. The next one is refused as server busy.
    /// </summary>
    /// <remarks>
    /// Our own limit, because Azure documents none. A session can be locked without having a message, so nothing else limits them.
    /// </remarks>
    internal const int MaxLocks = 65_536;

    // The longest time that a timer accepts, about 49 days.
    private static readonly TimeSpan MaxTimeout = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    private readonly SessionTable _table = new(size);
    private LinkedItems<SessionWaiter, SessionWaiter.Waiting> _waiters;
    private int _waiterCount;

    // Callers whose wait has ended, but that could not be told for lack of memory.
    private LinkedItems<SessionWaiter, SessionWaiter.Waiting> _untold;

    /// <summary>Whether a caller waits for a session. Called under the lock.</summary>
    internal bool HasWaiters => _waiterCount > 0;

    /// <summary>The number of session records in memory, for tests.</summary>
    internal int Count
    {
        get { lock (entity.SyncRoot) { return _table.Count; } }
    }

    /// <summary>The number of entries that fit without new memory, for tests.</summary>
    internal int Capacity
    {
        get { lock (entity.SyncRoot) { return _table.Capacity; } }
    }

    public ValueTask<BrokerResult<ISessionLock>> AcceptAsync(string? sessionId, TimeSpan timeout, CancellationToken ct)
    {
        if (ct.IsCancellationRequested)
        {
            return ValueTask.FromCanceled<BrokerResult<ISessionLock>>(ct);
        }

        // Any other negative time is a mistake of the caller, as for the timers and tasks of .NET.
        if (timeout != Timeout.InfiniteTimeSpan)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(timeout, TimeSpan.Zero);
        }

        // Otherwise the caller could get a session in which every message has expired.
        entity.ExpireBeforeReceive();
        var now = entity.GetNow();
        var followUp = default(FollowUp);
        SessionWaiter? waiter = null;
        BrokerError error;
        SessionLock? accepted = null;
        try
        {
            lock (entity.SyncRoot)
            {
                error = entity.StartReceive(now);
                if (error.IsSuccess)
                {
                    error = sessionId is null ? AcceptNext(now, ref followUp, out accepted) : Accept(sessionId, now, ref followUp, out accepted);
                }

                if (error.Code == BrokerErrorCode.Timeout && timeout != TimeSpan.Zero)
                {
                    if (_waiterCount >= MaxWaiters)
                    {
                        error = new BrokerError(BrokerErrorCode.ServerBusy, $"{MaxWaiters} callers already wait for a session.");
                    }
                    else if (!HasRoomForLock(now, ref followUp))
                    {
                        error = CreateTooManyLocksError();
                    }
                    else
                    {
                        waiter = new SessionWaiter();
                        _waiters.AddLast(waiter);
                        _waiterCount++;
                    }
                }

                entity.RecordReceive(error, now);
            }
        }
        finally
        {
            // Also when there was no memory for all of it: locks can have ended before.
            entity.Finish(followUp);
        }

        return waiter is null
            ? ValueTask.FromResult(new BrokerResult<ISessionLock>(error, accepted))
            : WaitAsync(waiter, timeout < MaxTimeout ? timeout : MaxTimeout, ct);
    }

    public BrokerResult<DateTimeOffset> RenewLock(string sessionId, ISessionLock? holder = null)
    {
        ArgumentNullException.ThrowIfNull(sessionId);

        var now = entity.GetNow();
        var followUp = default(FollowUp);
        BrokerError error;
        DateTimeOffset lockedUntil = default;
        lock (entity.SyncRoot)
        {
            error = CheckHeld(sessionId, holder, now, ref followUp, out var session);
            if (error.IsSuccess)
            {
                var held = session!.Lock!;
                var end = now + entity.LockDuration.Ticks;

                // First, because it can fail for lack of memory.
                ends.Renew(_table.GetTrackerKey(held), end);
                held.EndTicks = end;
                lockedUntil = held.LockedUntil;
            }
        }

        entity.Finish(followUp);
        return new BrokerResult<DateTimeOffset>(error, lockedUntil);
    }

    public SessionStateResult GetState(string sessionId, ISessionLock? holder = null)
    {
        ArgumentNullException.ThrowIfNull(sessionId);

        var now = entity.GetNow();
        var followUp = default(FollowUp);
        BrokerError error;
        byte[]? state;
        lock (entity.SyncRoot)
        {
            error = CheckHeld(sessionId, holder, now, ref followUp, out var session);
            state = session?.State;
        }

        entity.Finish(followUp);

        // Without the cast, null would become an empty ReadOnlyMemory through its conversion from an array.
        return new SessionStateResult(error, state is null ? (ReadOnlyMemory<byte>?)null : state);
    }

    public BrokerError SetState(
        string sessionId, ReadOnlyMemory<byte>? state, ISessionLock? holder = null, IBrokerTransaction? transaction = null)
    {
        ArgumentNullException.ThrowIfNull(sessionId);

        var maximum = entity.MaxMessageSizeInBytes;
        var refusal = default(BrokerError);
        byte[]? copy = null;
        if (state is { } bytes)
        {
            if (bytes.Length > maximum)
            {
                refusal = new BrokerError(
                    BrokerErrorCode.MessageSizeExceeded, $"The state of a session can have at most {maximum} bytes, but has {bytes.Length}.");
            }
            else
            {
                copy = bytes.ToArray();
            }
        }

        var now = entity.GetNow();
        var followUp = default(FollowUp);
        BrokerError error;
        if (transaction is not null)
        {
            error = SetStateInTransaction(sessionId, copy, holder, refusal, transaction, now, ref followUp);
        }
        else
        {
            lock (entity.SyncRoot)
            {
                error = CheckHeld(sessionId, holder, now, ref followUp, out var session);
                if (error.IsSuccess)
                {
                    error = refusal;
                }

                if (error.IsSuccess)
                {
                    error = _table.SetState(session!, copy, entity.MaxSizeInBytes, now);
                }
            }
        }

        if (!error.IsSuccess)
        {
            size.Memory.LogRefusal();
        }

        entity.Finish(followUp);
        return error;
    }

    public BrokerResult<IReadOnlyList<string>> List(DateTimeOffset? stateUpdatedAfter, int skip, int top)
    {
        // Looks at every session under the lock, about 5 ms for a million of them on an Apple silicon Mac. An ordered index would
        // avoid that, but every message that starts a session would pay for it. Sorting comes after the lock.
        var after = stateUpdatedAfter?.UtcTicks;
        var ids = new List<string>();
        lock (entity.SyncRoot)
        {
            var error = entity.CheckCanReceive();
            if (!error.IsSuccess)
            {
                return new BrokerResult<IReadOnlyList<string>>(error, null);
            }

            foreach (var session in _table.Sessions)
            {
                var isListed = after is null
                    ? session.State is not null || session.MessageCount > session.ScheduledCount
                    : session.StateChangedTicks > after;
                if (isListed)
                {
                    ids.Add(session.Id);
                }
            }
        }

        ids.Sort(StringComparer.Ordinal);
        return new BrokerResult<IReadOnlyList<string>>(default, [.. ids.Skip(skip).Take(top)]);
    }

    /// <summary>Returns the ready message that a consumer receives next. Called under the lock.</summary>
    /// <remarks>
    /// Nothing after the end of the lock, also when the timer has not rung yet: the timer then closes the consumer.
    /// </remarks>
    public static bool TryFindReady(Consumer consumer, long now, out long number)
    {
        number = 0;
        if (consumer.SessionLock is not { Session.Ready.First: { } message } held || now >= held.EndTicks)
        {
            return false;
        }

        number = message.Number;
        return true;
    }

    /// <summary>
    /// Returns the first message of a session that can be delivered, or null. The session can be locked. Called under the lock.
    /// </summary>
    public SessionMessage? FindFirstReady(string sessionId) => _table.Find(sessionId)?.Ready.First;

    /// <summary>Checks the session id of a message that is sent. Called without a lock.</summary>
    public static BrokerError CheckSend(string? sessionId) => sessionId switch
    {
        null => new BrokerError(BrokerErrorCode.NotAllowed, "The entity requires sessions, so every message needs a session id."),
        { Length: > MaxIdLength } => CreateIdTooLongError(),
        _ => default,
    };

    /// <summary>
    /// Checks that a session is locked, by <paramref name="holder"/> if that is given. A lock whose time is over ends here if the
    /// timer has not rung yet. Called under the lock.
    /// </summary>
    public BrokerError CheckHeld(string? sessionId, ISessionLock? holder, long now, ref FollowUp followUp, out Session? session)
    {
        session = null;
        var error = entity.CheckExists();
        if (!error.IsSuccess)
        {
            return error;
        }

        if (sessionId is null
            || _table.Find(sessionId) is not { Lock: { } held } found
            || (holder is not null && !ReferenceEquals(holder, held))
            || EndIfOver(held, now, ref followUp))
        {
            return new BrokerError(BrokerErrorCode.SessionLockLost);
        }

        session = found;
        return default;
    }

    /// <summary>Connects a new consumer to the lock that it was given. Called under the lock.</summary>
    public BrokerError Connect(Consumer consumer, ISessionLock? session, long now, ref FollowUp followUp)
    {
        if (session is null)
        {
            return new BrokerError(BrokerErrorCode.NotAllowed, "The entity requires sessions, so a receiver needs the lock of one.");
        }

        if (session is not SessionLock { Session: not null } held || !held.IsFrom(this) || EndIfOver(held, now, ref followUp))
        {
            return new BrokerError(BrokerErrorCode.SessionLockLost);
        }

        if (held.Consumer is not null)
        {
            return new BrokerError(BrokerErrorCode.NotAllowed, "The session already has a receiver.");
        }

        held.Consumer = consumer;
        consumer.SessionLock = held;
        return default;
    }

    /// <summary>Disconnects a consumer that is closed. Its session stays locked. Called under the lock.</summary>
    public static void Disconnect(Consumer consumer)
    {
        if (consumer.SessionLock is { } held)
        {
            held.Consumer = null;
            consumer.SessionLock = null;
        }
    }

    /// <summary>
    /// Adds a message that the store is about to add. Changes nothing when there is no memory for it. Followed by
    /// <see cref="MakeReady"/> unless it is scheduled. Called under the lock.
    /// </summary>
    public void Add(long number, string sessionId, bool isScheduled = false) => _table.Add(number, sessionId, isScheduled);

    /// <summary>
    /// Gives a scheduled message the number under which the store is about to make it active. Changes nothing when there is no memory
    /// for it. Followed by <see cref="MakeReady"/>. Called under the lock.
    /// </summary>
    public void Activate(long number, long newNumber) => _table.Activate(number, newNumber);

    /// <summary>
    /// Makes a message available again at its original place. The caller dispatches afterwards. Called under the lock.
    /// </summary>
    public void MakeReady(long number, long now)
    {
        var session = _table.MakeReady(number);
        if (session.Lock is null)
        {
            Offer(session, now);
        }
        else if (session.Lock.Consumer is { } consumer)
        {
            entity.Resume(consumer);
        }
    }

    /// <summary>
    /// Takes a message away from receivers, without forgetting it. <see cref="MakeReady"/> returns it. Called under the lock.
    /// </summary>
    public void SetAside(long number) => _table.SetAside(number);

    /// <summary>Forgets a message that leaves the entity. Called under the lock.</summary>
    public void Remove(long number) => _table.Remove(number);

    /// <summary>Creates the token for the next delivery to a consumer. Called under the lock.</summary>
    public Guid CreateToken(Consumer consumer) => _table.CreateToken(consumer.SessionLock!);

    /// <summary>
    /// Gets the memory for more deliveries, so that <see cref="OnDelivered"/> and <see cref="DeliverDeferred"/> cannot fail. Called
    /// under the lock.
    /// </summary>
    public void ReserveDeliveries(int count) => _table.Reserve(count);

    /// <summary>Records that a consumer accepted its next message. Called under the lock.</summary>
    public void OnDelivered(Consumer consumer, Guid token) => _table.Deliver(consumer.SessionLock!, token);

    /// <summary>Returns whether a stored message belongs to a session. Called under the lock.</summary>
    public bool IsInSession(long number, Session session) => ReferenceEquals(_table.FindSessionOf(number), session);

    /// <summary>
    /// Creates the token of a deferred message that is received under the lock of its session. Called under the lock.
    /// </summary>
    public Guid DeliverDeferred(long number, SessionLock held)
    {
        var token = _table.CreateToken(held);
        _table.DeliverDeferred(held, number, token);

        return token;
    }

    /// <summary>
    /// Finds the message of a lock token. Called under the lock.
    /// </summary>
    /// <param name="token">The token.</param>
    /// <param name="sessionId">The session that the client named, or null.</param>
    /// <param name="now">The time in UTC ticks.</param>
    /// <param name="followUp">Receives what is left to do.</param>
    /// <param name="number">The number of the message.</param>
    public BrokerError Validate(Guid token, string? sessionId, long now, ref FollowUp followUp, out long number)
    {
        number = 0;
        if (_table.FindLockOf(token) is not { } held || (sessionId is not null && sessionId != held.SessionId))
        {
            return new BrokerError(BrokerErrorCode.SessionLockLost);
        }

        if (_table.TryGetDelivered(token, out var message) && message.IsPending)
        {
            return CreateAlreadySettledError();
        }

        if (EndIfOver(held, now, ref followUp))
        {
            return new BrokerError(BrokerErrorCode.SessionLockLost);
        }

        if (message is null)
        {
            return new BrokerError(BrokerErrorCode.MessageLockLost);
        }

        number = message.Number;
        return default;
    }

    /// <summary>Ends a token that <see cref="Validate"/> found. Called under the lock.</summary>
    public void EndDelivery(Guid token)
    {
        if (_table.TryGetDelivered(token, out var message))
        {
            _table.EndDelivery(message);
        }
    }

    /// <summary>Ends a lock that the tracker reported as over. Called under the lock.</summary>
    public void Expire(long lockId, long now, ref FollowUp followUp)
    {
        if (_table.FindLock(lockId) is { } held)
        {
            End(held, countFailures: true, now, ref followUp);
        }
    }

    /// <summary>Copies messages of one session, in any state, in ascending sequence number. Called under the lock.</summary>
    public int Peek(MessageStore store, string sessionId, long fromSequenceNumber, Span<OutgoingDelivery> destination)
    {
        var limit = Math.Min(destination.Length, PeekScan.MaxMessages);
        var count = 0;
        var message = _table.Find(sessionId) is { } session ? _table.FindMessage(session, fromSequenceNumber) : null;
        for (; message is not null && count < limit; message = message.Next)
        {
            if (PeekScan.TryRead(store, message.Number, out destination[count]))
            {
                count++;
            }
        }

        return count;
    }

    /// <summary>Ends the wait of every caller with an error. Called under the lock.</summary>
    public void EndWaits(BrokerError reason)
    {
        while (_waiters.First is { } waiter)
        {
            Complete(waiter, new BrokerResult<ISessionLock>(reason, null), now: 0);
        }

        if (_untold.First is not null)
        {
            // Also for those from before, because the entity can have stopped the timer.
            ends.RetryAt(0);
        }
    }

    /// <summary>
    /// Tells the callers whose wait has ended what they got, when there was no memory for that before. Called under the lock, and after
    /// <see cref="LockTracker.EndRetry"/>.
    /// </summary>
    public void TellWaiters(long now)
    {
        while (_untold.First is { } waiter)
        {
            _untold.Remove(waiter);
            if (!TryTell(waiter, now))
            {
                return;
            }
        }
    }

    /// <summary>Removes everything from an entity that is being deleted. Called under the lock.</summary>
    public void Clear(BrokerError reason)
    {
        EndWaits(reason);
        _table.Clear();
    }

    /// <summary>Implements <see cref="ISessionLock.Release"/>.</summary>
    internal void Release(SessionLock held)
    {
        var now = entity.GetNow();
        var followUp = default(FollowUp);
        lock (entity.SyncRoot)
        {
            // Releasing a lock whose time is over comes too late: the deliveries count as failed.
            if (held.Session is not null && !EndIfOver(held, now, ref followUp))
            {
                if (held.PendingCount == 0)
                {
                    End(held, countFailures: false, now, ref followUp);
                }
                else
                {
                    // Unpin ends it.
                    CloseConsumer(held, now, ref followUp);
                    held.IsReleased = true;
                }
            }
        }

        entity.Finish(followUp);
    }

    private static BrokerError CreateIdTooLongError() =>
        new(BrokerErrorCode.InvalidArgument, $"A session id can have at most {MaxIdLength} characters.");

    private static BrokerError CreateTooManyLocksError() =>
        new(BrokerErrorCode.ServerBusy, $"{MaxLocks} sessions of the entity are already locked or waited for.");

    private BrokerError Accept(string sessionId, long now, ref FollowUp followUp, out SessionLock? accepted)
    {
        accepted = null;
        if (sessionId.Length > MaxIdLength)
        {
            return CreateIdTooLongError();
        }

        if (_table.Find(sessionId)?.Lock is { } held && !EndIfOver(held, now, ref followUp))
        {
            return new BrokerError(BrokerErrorCode.SessionCannotBeLocked);
        }

        // Before the session is created, so that a refused call leaves nothing behind.
        if (!HasRoomForLock(now, ref followUp))
        {
            return CreateTooManyLocksError();
        }

        // Ending the old lock, above, offers the session to the callers that wait for any session. One of them can have it now.
        var session = _table.GetOrAdd(sessionId);
        if (session.Lock is not null)
        {
            return new BrokerError(BrokerErrorCode.SessionCannotBeLocked);
        }

        try
        {
            accepted = Lock(session, now);
        }
        catch (OutOfMemoryException)
        {
            // It can be new, and nothing else would remove it.
            _table.RemoveIfUnused(session);
            throw;
        }

        return default;
    }

    /// <summary>Locks the session that has been available longest. When there is none, the error is a timeout.</summary>
    private BrokerError AcceptNext(long now, ref FollowUp followUp, out SessionLock? accepted)
    {
        // Locks that are over make their sessions available, also when the timer has not rung yet.
        while (_table.FirstAvailable is null && TryEndFirst(now, ref followUp))
        {
        }

        accepted = null;
        if (_table.FirstAvailable is not { } session)
        {
            return new BrokerError(BrokerErrorCode.Timeout);
        }

        if (!HasRoomForLock(now, ref followUp))
        {
            return CreateTooManyLocksError();
        }

        accepted = Lock(session, now);
        return default;
    }

    /// <summary>
    /// Returns whether one more session can be locked or waited for. At the limit, locks that are over end here if the timer has not
    /// rung yet.
    /// </summary>
    private bool HasRoomForLock(long now, ref FollowUp followUp)
    {
        while (_table.LockCount + _waiterCount >= MaxLocks)
        {
            if (!TryEndFirst(now, ref followUp))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Ends the lock whose time is over for longest. Returns false when there is none.</summary>
    private bool TryEndFirst(long now, ref FollowUp followUp)
    {
        if (!ends.TryGetEnded(now, out var key, out var lockId))
        {
            return false;
        }

        Expire(lockId, now, ref followUp);
        ends.Remove(key);

        return true;
    }

    /// <summary>Locks a session. Changes nothing when there is no memory for it.</summary>
    private SessionLock Lock(Session session, long now)
    {
        ends.Reserve();
        var added = _table.Lock(session, this, now + entity.LockDuration.Ticks);
        ends.Add(_table.GetTrackerKey(added), new MessageLock(added.Id, added.EndTicks));

        return added;
    }

    /// <summary>
    /// Gives a session with a ready message to the caller that waits longest, or lets it wait for one. Never fails, because the caller
    /// is in the middle of a change. Without memory for the lock, the session waits for the next call that asks for one.
    /// </summary>
    private void Offer(Session session, long now)
    {
        if (_waiters.First is { } waiter && TryLock(session, now) is { } held)
        {
            entity.RecordActivity(now);
            Complete(waiter, new BrokerResult<ISessionLock>(default, held), now);
        }
        else
        {
            _table.MakeAvailable(session);
        }
    }

    private SessionLock? TryLock(Session session, long now)
    {
        try
        {
            return Lock(session, now);
        }
        catch (OutOfMemoryException)
        {
            return null;
        }
    }

    /// <summary>
    /// Returns whether a lock is over, and ends it. One that a transaction needs is over as well, but keeps its session until
    /// <see cref="Unpin"/>.
    /// </summary>
    private bool EndIfOver(SessionLock held, long now, ref FollowUp followUp)
    {
        if (now < held.EndTicks && !held.IsReleased)
        {
            return false;
        }

        if (held.PendingCount == 0)
        {
            End(held, countFailures: true, now, ref followUp);
        }

        return true;
    }

    /// <summary>
    /// Ends a lock. Its messages return first, so that the next receiver gets them in order. Changes nothing when there is no memory for
    /// it: the lock then ends when its time is over.
    /// </summary>
    private void End(SessionLock held, bool countFailures, long now, ref FollowUp followUp)
    {
        ReserveReturns(held, countFailures, now, ref followUp);
        CloseConsumer(held, now, ref followUp);
        while ((held.Delivered.First ?? held.Fetched.First) is { } message)
        {
            _table.EndDelivery(message);
            if (countFailures)
            {
                entity.CountFailedDelivery(message.Number, now, ref followUp);
            }
            else
            {
                entity.MakeReady(message.Number, now);
            }
        }

        var session = held.Session!;
        ends.Remove(_table.GetTrackerKey(held));
        _table.Unlock(held);
        if (session.Ready.First is not null)
        {
            Offer(session, now);
        }

        if (ends.Count == 0)
        {
            // Turns the timer off.
            ends.RestartTimer();
        }
    }

    /// <summary>Gets the memory for the return of all messages of a lock, so that it cannot fail after the first one.</summary>
    private void ReserveReturns(SessionLock held, bool countFailures, long now, ref FollowUp followUp)
    {
        var exhausted = 0;
        var expired = 0;
        Count(held.Delivered.First);
        Count(held.Fetched.First);
        entity.ReserveReturns(exhausted, expired, ref followUp);

        void Count(SessionMessage? message)
        {
            for (; message is not null; message = message.NextInGroup)
            {
                var kind = entity.GetReturn(message.Number, countFailures, now);
                exhausted += kind == ReturnKind.Exhausted ? 1 : 0;
                expired += kind == ReturnKind.Expired ? 1 : 0;
            }
        }
    }

    /// <summary>Removes the consumer of a lock. Changes nothing when there is no memory to notify it.</summary>
    private void CloseConsumer(SessionLock held, long now, ref FollowUp followUp)
    {
        if (held.Consumer is { } consumer)
        {
            followUp.NotifyClosed(consumer);
            entity.RecordEndOfReceive(consumer, now);
            entity.RemoveConsumer(consumer);
        }
    }

    /// <summary>
    /// Ends the wait of a caller with a result. Never fails, because the caller of this is in the middle of a change. Called under the
    /// lock.
    /// </summary>
    private void Complete(SessionWaiter waiter, BrokerResult<ISessionLock> result, long now)
    {
        _waiters.Remove(waiter);
        _waiterCount--;
        waiter.End(result);
        TryTell(waiter, now);
    }

    /// <summary>
    /// Lets a caller continue with its result. Without memory for that, the timer of the locks tries again: the caller can hold a session
    /// that nobody else can get.
    /// </summary>
    private bool TryTell(SessionWaiter waiter, long now)
    {
        if (waiter.TryContinue())
        {
            return true;
        }

        _untold.AddLast(waiter);
        ends.RetryAt(now + LockTimer.RetryDelay.Ticks);

        return false;
    }

    private async ValueTask<BrokerResult<ISessionLock>> WaitAsync(SessionWaiter waiter, TimeSpan timeout, CancellationToken ct)
    {
        BrokerResult<ISessionLock> result;

        // Both are disposed without the entity lock. Disposing the registration waits for its callback, which takes that lock. The timer
        // rings again until then, in case that its callback had no memory. When the wait has ended, that does nothing.
        using (connectionClock.CreateTimer(_ => OnWaitTimeout(waiter), null, timeout, LockTimer.RetryDelay))
        using (ct.UnsafeRegister(_ => EndWait(waiter), null))
        {
            result = await waiter.Task.ConfigureAwait(false);
        }

        if (ct.IsCancellationRequested)
        {
            // The caller has gone, and may have got a session at the same moment.
            result.Value?.Release();
            ct.ThrowIfCancellationRequested();
        }

        return result;
    }

    /// <summary>The callback of a timer, which rings again. An exception would end the process.</summary>
    private void OnWaitTimeout(SessionWaiter waiter)
    {
        try
        {
            EndWait(waiter);
        }
        catch (OutOfMemoryException exception)
        {
            BrokerLog.EndingWaitFailed(logger, exception, entity.Path);
        }
    }

    /// <summary>Ends the wait of one caller, unless it already has a session or an error. Called without a lock.</summary>
    private void EndWait(SessionWaiter waiter)
    {
        var now = entity.GetNow();
        lock (entity.SyncRoot)
        {
            if (waiter.IsWaiting)
            {
                entity.RecordActivity(now);
                Complete(waiter, new BrokerResult<ISessionLock>(new BrokerError(BrokerErrorCode.Timeout), null), now);
            }
        }

        // For a caller that could not be told.
        ends.UpdateTimer();
    }
}
