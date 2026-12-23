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
    /// <param name="token">A token that <see cref="Validate"/> found.</param>
    public SessionLock Pin(Guid token)
    {
        _table.TryGetDelivered(token, out var message);
        message!.IsPending = true;
        var held = message.Session.Lock!;
        Pin(held);

        return held;
    }

    /// <summary>Undoes <see cref="Pin(Guid)"/>, because the transaction was rolled back. Called under the lock.</summary>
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
    /// its time is over. Called under the lock.
    /// </summary>
    public void Unpin(SessionLock held, long now, ref FollowUp followUp)
    {
        if (held.Session is null || --held.PendingCount > 0)
        {
            return;
        }

        if (held.IsReleased)
        {
            End(held, countFailures: false, now, ref followUp);
        }
        else if (!EndIfOver(held, now, ref followUp))
        {
            ends.Resume(_table.GetTrackerKey(held));
        }
    }

    private void Pin(SessionLock held)
    {
        if (held.PendingCount++ == 0)
        {
            ends.Suspend(_table.GetTrackerKey(held));
        }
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

            // Only what is new counts for the entity, but both states are in memory until the end.
            var growth = Math.Max(SessionTable.GetGrowth(session!, state), 0);
            var overhead = (state?.Length ?? 0) - growth + MemoryOverhead.GetPendingState(state);
            error = size.TryReserve(growth, overhead, entity.MaxSizeInBytes);
            if (!error.IsSuccess)
            {
                size.Memory.RecordRefusal(error.Code);

                return error;
            }

            size.AddPending(growth);
            var held = session!.Lock!;
            Pin(held);
            entry.Add(new PendingState(this, held, state, growth, overhead));

            return default;
        }
    }

    /// <summary>The state that a session gets when a transaction commits. The lock of the session does not end meanwhile.</summary>
    private sealed class PendingState(SessionManager sessions, SessionLock held, byte[]? state, long growth, long overhead)
        : TransactionOperation
    {
        public override void Include(TransactionCommit commit) => commit.Include(sessions.Entity);

        public override BrokerError Check() => sessions.Entity.CheckExists();

        public override void Apply(TransactionCommit commit)
        {
            sessions._table.SetReservedState(held.Session!, state, commit.Now);
            Release();
            sessions.Unpin(held, commit.Now, ref commit[sessions.Entity].FollowUp);
        }

        public override void Undo(long now)
        {
            var followUp = default(FollowUp);
            lock (sessions.Entity.SyncRoot)
            {
                sessions.Unpin(held, now, ref followUp);
            }

            sessions.Entity.Finish(followUp);
            Release();
        }

        private void Release()
        {
            sessions.Size.AddPending(-growth);
            sessions.Size.Release(growth, overhead);
        }
    }

    private MessageEntity Entity => entity;

    private EntitySize Size => size;
}
