namespace Route127.Azure.Broker;

/// <content>What a <see cref="BrokerTransaction"/> does to sessions.</content>
internal sealed partial class SessionManager
{
    internal static BrokerError CreateAlreadySettledError() =>
        new(BrokerErrorCode.NotAllowed, "The message is already settled in a transaction that has not ended.");

    /// <summary>
    /// Keeps a delivered message, and with it the lock of its session, until <see cref="Return"/>, or until the message is settled and
    /// <see cref="Unpin"/> is called. Called under the lock.
    /// </summary>
    /// <remarks>Changes nothing when there is no memory for it.</remarks>
    /// <param name="token">A token that <see cref="Validate"/> found.</param>
    /// <param name="held">The result of <see cref="GetLock"/>.</param>
    public void Pin(Guid token, SessionLock held)
    {
        Pin(held);
        _table.TryGetDelivered(token, out var message);
        message!.IsPending = true;
    }

    /// <summary>Returns the lock under which a message was delivered. Called under the lock.</summary>
    /// <param name="token">A token that <see cref="Validate"/> found.</param>
    public SessionLock GetLock(Guid token) => _table.FindLockOf(token)!;

    /// <summary>Undoes <see cref="Pin(Guid, SessionLock)"/>, because the transaction was rolled back. Called under the lock.</summary>
    public void Return(Guid token, SessionLock held, long now, ref FollowUp followUp)
    {
        if (_table.TryGetDelivered(token, out var message))
        {
            message.IsPending = false;
        }

        Unpin(held, now, ref followUp);
    }

    /// <summary>
    /// Ends the need of one operation for a session lock. After the last one, the lock ends if its receiver has released it or if
    /// its time is over. Called under the lock. Never fails for lack of memory, because other operations of the transaction follow.
    /// </summary>
    public void Unpin(SessionLock held, long now, ref FollowUp followUp)
    {
        if (held.Session is null || --held.PendingCount > 0)
        {
            return;
        }

        if (held.IsReleased || now >= held.EndTicks)
        {
            try
            {
                End(held, countFailures: !held.IsReleased, now, ref followUp);
                return;
            }
            catch (OutOfMemoryException)
            {
                // The timer ends it.
            }
        }

        ends.Resume(_table.GetTrackerKey(held));
    }

    private void Pin(SessionLock held)
    {
        if (held.PendingCount == 0)
        {
            ends.Suspend(_table.GetTrackerKey(held));
        }

        held.PendingCount++;
    }

    private BrokerError SetStateInTransaction(
        string sessionId, byte[]? state, ISessionLock? holder, BrokerError refusal, IBrokerTransaction transaction, long now,
        ref FollowUp followUp)
    {
        using var entry = BrokerTransaction.Enter(transaction, entity.TransactionGroup, messages: 0, now);
        lock (entity.SyncRoot)
        {
            // A deleted entity does not exist, whatever the transaction is.
            var error = entity.CheckExists();
            if (error.IsSuccess)
            {
                error = entry.Error;
            }

            Session? session = null;
            if (error.IsSuccess)
            {
                error = CheckHeld(sessionId, holder, now, ref followUp, out session);
            }

            if (error.IsSuccess)
            {
                error = refusal;
            }

            if (!error.IsSuccess)
            {
                return error;
            }

            // Everything that needs memory comes before the first change.
            var held = session!.Lock!;
            var operation = new PendingState(this, held, state);
            entry.Reserve();
            if (held.PendingCount == 0)
            {
                ends.ReserveSuspension();
            }

            error = _table.TryReserveState(held, state, entity.MaxSizeInBytes);
            if (!error.IsSuccess)
            {
                return error;
            }

            Pin(held);
            entry.Add(operation);

            return default;
        }
    }

    /// <summary>The state that a session gets when a transaction commits. The lock of the session does not end meanwhile.</summary>
    private sealed class PendingState(SessionManager sessions, SessionLock held, byte[]? state) : TransactionOperation
    {
        public override void Include(TransactionCommit commit) => commit.Include(sessions.Entity);

        public override BrokerError Check() => sessions.Entity.CheckExists();

        public override void Apply(TransactionCommit commit)
        {
            sessions._table.SetReservedState(held, state, commit.Now);
            sessions._table.EndReservedState(held, state);
        }

        public override void LetGo(TransactionCommit commit) =>
            sessions.Unpin(held, commit.Now, ref commit[sessions.Entity].FollowUp);

        public override void Undo(long now)
        {
            var followUp = default(FollowUp);
            lock (sessions.Entity.SyncRoot)
            {
                sessions._table.EndReservedState(held, state);
                sessions.Unpin(held, now, ref followUp);
            }

            sessions.Entity.Finish(followUp);
        }
    }

    private MessageEntity Entity => entity;
}
