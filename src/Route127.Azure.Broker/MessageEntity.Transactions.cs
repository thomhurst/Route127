namespace Route127.Azure.Broker;

/// <content>What a <see cref="BrokerTransaction"/> does to the entity.</content>
internal sealed partial class MessageEntity : ITransactionTarget
{
    /// <inheritdoc/>
    public object TransactionGroup
    {
        get
        {
            var owner = _parent ?? this;

            return owner.Topic ?? (object)owner;
        }
    }

    public string TransactionPath
    {
        get
        {
            var owner = _parent ?? this;

            return owner.Topic?.Path ?? owner.Path;
        }
    }

    Lock ITransactionTarget.SyncRoot => _lock;

    EntitySize ITransactionTarget.Size => _size;

    DuplicateDetector? ITransactionTarget.Duplicates => Duplicates;

    public SendResult EnqueueTransfer(string destinationPath, EncodedMessage message, in SendOptions options, IBrokerTransaction transaction)
    {
        ArgumentNullException.ThrowIfNull(message);

        return new SendResult(EnqueueTransferBatch(destinationPath, [new EnqueueItem(message, options)], transaction), 0);
    }

    public BrokerError EnqueueTransferBatch(string destinationPath, ReadOnlySpan<EnqueueItem> items, IBrokerTransaction transaction)
    {
        ArgumentNullException.ThrowIfNull(destinationPath);
        ArgumentNullException.ThrowIfNull(transaction);

        return PendingTransfer.Send(this, _forwarding, destinationPath, items, transaction, GetNow());
    }

    BrokerError ITransactionTarget.CheckOptions(in SendOptions options) => CheckSend(options);

    BrokerError ITransactionTarget.TryReserve(long bytes, long overhead, ForwardingCredit? credit)
    {
        var error = default(BrokerError);
        TryReserve(bytes, overhead, credit, ref error);

        return error;
    }

    void ITransactionTarget.RecordRefusal(BrokerErrorCode code) => RecordRefusal(code);

    EncodedMessage ITransactionTarget.Prepare(EncodedMessage message, bool isScheduled) =>
        !isScheduled && DeadLettering.IsHeaderTooLarge(message)
            ? DeadLettering.AddReason(message, DeadLettering.HeaderSizeExceeded, DeadLettering.HeaderSizeExceededDescription, _rewriter, _reasonLog)
            : message;

    long ITransactionTarget.GetSize(EncodedMessage message) => message.OwnedSize;

    long ITransactionTarget.GetOverhead(in EnqueueItem item, bool isScheduled) =>
        GetOverhead(item.Options, isDeadLetteredAtOnce: !isScheduled && DeadLettering.IsHeaderTooLarge(item.Message))
        + item.Message.GetOwnedOverhead(withChunks: true);

    BrokerError ITransactionTarget.CheckCanSend() => CheckCanSend();

    long ITransactionTarget.ReserveNumber() => _store.SkipNumber();

    bool ITransactionTarget.IsScheduled(long number) => IsScheduled(number);

    void ITransactionTarget.RemoveScheduled(ReadOnlySpan<long> numbers) => _schedule!.Cancel(numbers, RemoveMessage);

    void ITransactionTarget.RecordActivity(long now) => RecordActivity(now);

    BrokerError ITransactionTarget.AddTransfer(string destination, EncodedMessage message, in SendOptions options) =>
        AddTransfer(destination, message, options);

    PendingSends ITransactionTarget.CreateSends() => new QueueSends(this);

    void ITransactionTarget.Include(TransactionCommit commit) => commit.Include(this);

    /// <summary>
    /// Gives messages to consumers after a commit has made all of its changes. Called under the locks of all of its entities.
    /// </summary>
    /// <param name="hasSent">Whether the commit stored messages that were sent.</param>
    /// <param name="now">The time of the commit, in UTC ticks.</param>
    internal void DispatchCommitted(bool hasSent, long now)
    {
        if (hasSent)
        {
            DispatchSent(now);
        }
        else
        {
            DispatchAndMarkAccessed(now);
        }
    }

    /// <summary>
    /// Does the same as <see cref="AddCopies"/> for a commit, which dispatches later. Called under the locks of the subscription and
    /// its subqueue.
    /// </summary>
    internal void AddCommittedCopies(ReadOnlySpan<TopicCopy> copies, long firstNumber, TransactionCommit commit)
    {
        if (_isDeleted || !IsCollecting)
        {
            foreach (ref readonly var copy in copies)
            {
                copy.Drop(_sessions is not null, _size);
            }

            return;
        }

        foreach (ref readonly var copy in copies)
        {
            var record = CreateRecord(copy, firstNumber, forwarded: default, commit.Now, activated: default);
            if (copy.IsDeadLettered)
            {
                DeadLetterQueue!._store.Add(record, StoredState.Ready);
                commit[this].DeadLetteredCount++;
            }
            else
            {
                AddReady(record, copy.TimeToLive, copy.SessionId, commit.Now);
            }
        }

        commit[this].HasSent = true;
    }

    /// <summary>Logs the messages that a commit stored directly in the dead-letter subqueue. Called without any broker lock.</summary>
    internal void LogStoredDeadLettered(int count) => BrokerLog.CopiesDeadLettered(_logger, count, Path);

    private SendResult EnqueueInTransaction(EncodedMessage message, in SendOptions options, IBrokerTransaction transaction)
    {
        long number = 0;
        var error = EnqueueBatchInTransaction([new EnqueueItem(message, options)], new Span<long>(ref number), transaction);

        return new SendResult(error, number);
    }

    private BrokerError EnqueueBatchInTransaction(
        ReadOnlySpan<EnqueueItem> items, Span<long> sequenceNumbers, IBrokerTransaction transaction)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(sequenceNumbers.Length, items.Length);

        return PendingSends.Send(this, items, sequenceNumbers, transaction, GetNow());
    }

    /// <summary>Checks a settlement, and keeps the lock of its message until the transaction ends.</summary>
    private BrokerError SettleInTransaction(Guid lockToken, in Settlement settlement, IBrokerTransaction transaction)
    {
        var error = CheckSettle(settlement);
        EncodedMessage? changed = null;
        if (error.IsSuccess && GetChanges(settlement) is { } changes)
        {
            error = TryRead(lockToken, settlement, out var original);
            if (error.IsSuccess)
            {
                var rewritten = _rewriter.Apply(original!, changes);
                error = rewritten.Error;
                changed = rewritten.Value;
            }
        }

        var now = GetNow();
        var followUp = default(FollowUp);
        using (var entry = BrokerTransaction.Enter(transaction, TransactionGroup, messages: 0, now))
        {
            error = entry.Error.IsSuccess ? error : entry.Error;
            lock (_lock)
            {
                var stateError = CheckExists();
                error = stateError.IsSuccess ? error : stateError;
                long number = 0;
                if (error.IsSuccess)
                {
                    error = Validate(lockToken, settlement, now, ref followUp, out number);
                }

                if (error.IsSuccess)
                {
                    // Everything that needs memory comes before the first change, because nothing would return the lock.
                    var held = _sessions?.GetLock(lockToken);
                    var operation = new PendingSettlement(this, lockToken, number, settlement.Kind, changed, held);
                    entry.Reserve();
                    if (held is null)
                    {
                        _locks.Suspend(lockToken);
                    }
                    else
                    {
                        _sessions!.Pin(lockToken, held);
                    }

                    operation.HoldChanged();
                    entry.Add(operation);
                }
            }
        }

        Finish(followUp);

        return error;
    }

    /// <summary>The messages that a transaction sends to the queue.</summary>
    private sealed class QueueSends(MessageEntity queue) : PendingSends(queue)
    {
        protected override void StoreImmediate(TransactionCommit commit)
        {
            var items = Immediate;
            var isDuplicate = RememberIds(items, commit.Now);
            ReleaseDuplicates(items, isDuplicate, isScheduled: false);
            for (var i = 0; i < items.Length; i++)
            {
                if (isDuplicate[i])
                {
                    continue;
                }

                ref readonly var item = ref items[i];
                item.Message.HoldChunks(queue._size.Memory, isReserved: true);
                var record = CreateRecord(item.Message, forwarded: default, commit.Now);
                if (DeadLettering.IsHeaderTooLarge(item.Message))
                {
                    // It has its reason already. Its number is one of the queue, as if it had been there.
                    record.EnqueuedSequenceNumber = queue._store.SkipNumber();
                    queue.DeadLetterQueue!._store.Add(record, StoredState.Ready);
                    commit[queue].DeadLetteredCount++;
                }
                else
                {
                    queue.AddReady(record, item.Options.TimeToLive, item.Options.SessionId, commit.Now);
                }
            }

            commit[queue].HasSent = true;
        }

        protected override void StoreScheduled(ReadOnlySpan<bool> isDuplicate, TransactionCommit commit)
        {
            for (var i = 0; i < isDuplicate.Length; i++)
            {
                if (!isDuplicate[i])
                {
                    ref readonly var item = ref Scheduled[i];
                    item.Message.HoldChunks(queue._size.Memory, isReserved: true);
                    queue.AddScheduled(CreateRecord(item.Message, forwarded: default, commit.Now), item.Options, ScheduledNumbers[i]);
                }
            }

            commit[queue].HasSent = true;
        }
    }

    /// <summary>A message that a transaction settles. Its lock does not end meanwhile.</summary>
    private sealed class PendingSettlement : TransactionOperation
    {
        private readonly MessageEntity _entity;
        private readonly Guid _lockToken;
        private readonly long _number;
        private readonly SettlementKind _kind;
        private readonly EncodedMessage? _changed;
        private readonly SessionLock? _held;

        public PendingSettlement(
            MessageEntity entity, Guid lockToken, long number, SettlementKind kind, EncodedMessage? changed, SessionLock? held)
        {
            _entity = entity;
            _lockToken = lockToken;
            _number = number;
            _kind = kind;
            _changed = changed;
            _held = held;
        }

        // Without the chunks of a large message.
        private long ChangedCharge => _changed is null ? 0 : _changed.Bytes.Length + MemoryOverhead.Message;

        /// <summary>Counts the changed message. Called once, when the operation becomes part of the transaction.</summary>
        public void HoldChanged()
        {
            if (_changed is not null)
            {
                // As without a transaction, whatever the limit is.
                _entity._size.Memory.Add(ChangedCharge);

                // The entity can be deleted before the transaction ends.
                _changed.HoldChunks(_entity._size.Memory, isReserved: false);
            }
        }

        public override void Include(TransactionCommit commit) => commit.Include(_entity);

        // The status does not matter: a message that a client holds can be settled when the entity is disabled.
        public override BrokerError Check() => _entity.CheckExists();

        // A message that failed too often follows after the locks, as without a transaction.
        public override void Apply(TransactionCommit commit)
        {
            ref var followUp = ref commit[_entity].FollowUp;
            _entity.Apply(_lockToken, _number, _kind, _changed, commit.Now, ref followUp, dispatches: false);
            if (_held is not null)
            {
                _entity._sessions!.Unpin(_held, commit.Now, ref followUp);
            }

            ReleaseChanged();
        }

        public override void OnCommitted()
        {
            if (_kind == SettlementKind.DeadLetter)
            {
                _entity.LogDeadLetteredByReceiver(_number);
            }
        }

        public override void Undo(long now)
        {
            var followUp = default(FollowUp);
            lock (_entity._lock)
            {
                if (!_entity._isDeleted)
                {
                    Return(now, ref followUp);
                    _entity.DispatchAndMarkAccessed(now);
                }
            }

            _entity.Finish(followUp);
            ReleaseChanged();
        }

        /// <summary>Lets the lock end again, at once when its time is over. Without memory for that, the timer ends it.</summary>
        private void Return(long now, ref FollowUp followUp)
        {
            if (_held is not null)
            {
                _entity._sessions!.Return(_lockToken, _held, now, ref followUp);
            }
            else if (_entity._locks.Resume(_lockToken).EndTicks <= now)
            {
                try
                {
                    _entity.CountFailedDelivery(_number, now, ref followUp);
                    _entity._locks.Remove(_lockToken);
                }
                catch (OutOfMemoryException)
                {
                    // The other operations of the transaction still have to return.
                }
            }
        }

        private void ReleaseChanged()
        {
            if (_changed is not null)
            {
                _entity._size.Memory.Release(ChangedCharge);
                _changed.ReleaseChunks(_entity._size.Memory);
            }
        }
    }
}
