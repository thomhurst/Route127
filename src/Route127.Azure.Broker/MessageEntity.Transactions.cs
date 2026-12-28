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

    long ITransactionTarget.GetOverhead(in EnqueueItem item, bool isScheduled) =>
        GetOverhead(item.Options, isDeadLetteredAtOnce: !isScheduled && DeadLettering.IsHeaderTooLarge(item.Message))
        + item.Message.GetChunkOverhead(withChunks: true);

    BrokerError ITransactionTarget.CheckCanSend() => CheckCanSend();

    long ITransactionTarget.ReserveNumber() => _store.SkipNumber();

    bool ITransactionTarget.IsScheduled(long number) => IsScheduled(number);

    void ITransactionTarget.RemoveScheduled(ReadOnlySpan<long> numbers) => _schedule!.Cancel(numbers);

    void ITransactionTarget.RecordActivity(long now) => RecordActivity(now);

    TransferList ITransactionTarget.Transfers => Transfers;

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
    /// Stores copies for a commit, or none when there is no memory. Does nothing when the subscription no longer gets messages. Followed
    /// by <see cref="ApplyCopies"/> or <see cref="RemoveCommittedCopies"/>. Called under the locks of the subscription and its subqueue.
    /// </summary>
    internal StoredCopies StoreCommittedCopies(ReadOnlySpan<TopicCopy> copies, ReadOnlySpan<bool> isDuplicate, long firstNumber, long now)
    {
        var stored = new StoredCopies(_store.NextNumber, DeadLetterQueue!._store.NextNumber);
        if (CanCollect)
        {
            StoreCopies(copies, isDuplicate, firstNumber, forwarded: default, now, activated: default);
        }

        return stored;
    }

    /// <summary>
    /// Undoes <see cref="StoreCommittedCopies"/>, so that the caller has the copies again. Needs no memory. Called under the same hold of
    /// the locks.
    /// </summary>
    internal void RemoveCommittedCopies(ReadOnlySpan<TopicCopy> copies, ReadOnlySpan<bool> isDuplicate, StoredCopies stored)
    {
        if (CanCollect)
        {
            RemoveCopies(copies, isDuplicate, stored.First, stored.FirstDeadLettered);
        }
    }

    /// <summary>
    /// Finishes <see cref="StoreCommittedCopies"/>. The commit dispatches later. Needs no memory. Called under the same hold of the locks.
    /// </summary>
    /// <param name="copies">The same copies, without those of duplicates.</param>
    /// <param name="stored">The result of <see cref="StoreCommittedCopies"/>.</param>
    /// <param name="commit">The commit.</param>
    internal void ApplyCopies(ReadOnlySpan<TopicCopy> copies, StoredCopies stored, TransactionCommit commit)
    {
        if (!CanCollect)
        {
            DropCopies(copies);
            return;
        }

        foreach (ref readonly var copy in copies)
        {
            commit[this].DeadLetteredCount += copy.IsDeadLettered ? 1 : 0;
        }

        MakeSessionsReady(stored.First, commit.Now);
        commit[this].HasSent = true;
    }

    /// <summary>Where the copies of one commit start.</summary>
    /// <param name="First">The number of the first one in the subscription.</param>
    /// <param name="FirstDeadLettered">The number of the first one in its dead-letter subqueue.</param>
    internal readonly record struct StoredCopies(long First, long FirstDeadLettered);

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
                    var operation = PendingSettlement.Create(this, lockToken, number, settlement.Kind, changed, held);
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
        // Where the immediate messages start, in the queue and in its dead-letter subqueue.
        private long _first;
        private long _firstDeadLettered;

        protected override void StoreMessages(
            ReadOnlySpan<bool> isImmediateDuplicate, ReadOnlySpan<bool> isScheduledDuplicate, TransactionCommit commit)
        {
            _first = queue._store.NextNumber;
            _firstDeadLettered = queue.DeadLetterQueue!._store.NextNumber;
            var immediate = 0;
            var scheduled = 0;
            try
            {
                for (; immediate < isImmediateDuplicate.Length; immediate++)
                {
                    if (!isImmediateDuplicate[immediate])
                    {
                        StoreImmediate(Immediate[immediate], commit.Now);
                    }
                }

                for (; scheduled < isScheduledDuplicate.Length; scheduled++)
                {
                    if (!isScheduledDuplicate[scheduled])
                    {
                        ref readonly var item = ref Scheduled[scheduled];
                        queue.AddScheduled(
                            CreateRecord(item.Message, forwarded: default, commit.Now), item.Options, ScheduledNumbers[scheduled]);
                        item.Message.HoldChunks(queue._size.Memory, isReserved: true);
                    }
                }
            }
            catch
            {
                RemoveMessages(isImmediateDuplicate[..immediate], isScheduledDuplicate[..scheduled]);
                throw;
            }
        }

        protected override void RemoveMessages(ReadOnlySpan<bool> isImmediateDuplicate, ReadOnlySpan<bool> isScheduledDuplicate)
        {
            CountAgain(Immediate[..isImmediateDuplicate.Length], isImmediateDuplicate, isScheduled: false);
            CountAgain(Scheduled[..isScheduledDuplicate.Length], isScheduledDuplicate, isScheduled: true);
            queue.RemoveAddedFrom(_first);
            queue.DeadLetterQueue!.RemoveAddedFrom(_firstDeadLettered);
            for (var i = 0; i < isScheduledDuplicate.Length; i++)
            {
                if (!isScheduledDuplicate[i])
                {
                    queue.RemoveAdded(ScheduledNumbers[i]);
                }
            }
        }

        protected override void ApplyMessages(ReadOnlySpan<bool> isImmediateDuplicate, TransactionCommit commit)
        {
            ReleaseDuplicates(Immediate, isImmediateDuplicate, isScheduled: false);
            for (var i = 0; i < isImmediateDuplicate.Length; i++)
            {
                if (!isImmediateDuplicate[i] && DeadLettering.IsHeaderTooLarge(Immediate[i].Message))
                {
                    commit[queue].DeadLetteredCount++;
                }
            }

            queue.MakeSessionsReady(_first, commit.Now);
            commit[queue].HasSent = true;
        }

        private void StoreImmediate(in EnqueueItem item, long now)
        {
            var record = CreateRecord(item.Message, forwarded: default, now);
            if (DeadLettering.IsHeaderTooLarge(item.Message))
            {
                // It has its reason already. Its number is one of the queue, as if it had been there.
                var deadLetters = queue.DeadLetterQueue!._store;
                deadLetters.Reserve();
                record.EnqueuedSequenceNumber = queue._store.SkipNumber();
                deadLetters.Add(record, StoredState.Ready);
            }
            else
            {
                queue.AddReady(record, item.Options.TimeToLive, item.Options.SessionId);
            }

            item.Message.HoldChunks(queue._size.Memory, isReserved: true);
        }
    }

    /// <summary>A message that a transaction settles. Its lock does not end meanwhile.</summary>
    private class PendingSettlement : TransactionOperation
    {
        private readonly MessageEntity _entity;
        private readonly Guid _lockToken;
        private readonly long _number;
        private readonly SettlementKind _kind;
        private readonly EncodedMessage? _changed;
        private readonly SessionLock? _held;

        /// <summary>Creates the operation. Most settlements change no message, so the others have a type of their own.</summary>
        public static PendingSettlement Create(
            MessageEntity entity, Guid lockToken, long number, SettlementKind kind, EncodedMessage? changed, SessionLock? held) =>
            kind == SettlementKind.DeadLetter ? new PendingMove(entity, lockToken, number, changed, held)
            : changed is not null ? new PendingChange(entity, lockToken, number, kind, changed, held)
            : new PendingSettlement(entity, lockToken, number, kind, changed, held);

        protected PendingSettlement(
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

        public override void Store(TransactionCommit commit)
        {
            if (_kind is SettlementKind.Release or SettlementKind.Abandon)
            {
                commit.ReserveReturn(
                    _entity, _entity.GetReturn(_number, isFailure: _kind == SettlementKind.Abandon, commit.Now));
            }
        }

        // A message that failed too often follows after the locks, as without a transaction.
        public override void Apply(TransactionCommit commit)
        {
            _entity.EndLock(_lockToken);
            _entity.Return(_number, _kind, commit.Now, ref commit[_entity].FollowUp);
            ReleaseChanged();
        }

        public override void LetGo(TransactionCommit commit)
        {
            if (_held is not null)
            {
                _entity._sessions!.Unpin(_held, commit.Now, ref commit[_entity].FollowUp);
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

        /// <summary>Moves the message to the dead-letter subqueue.</summary>
        private sealed class PendingMove(
            MessageEntity entity, Guid lockToken, long number, EncodedMessage? changed, SessionLock? held)
            : PendingSettlement(entity, lockToken, number, SettlementKind.DeadLetter, changed, held)
        {
            // Its number in the subqueue.
            private long _movedNumber;

            public override void Store(TransactionCommit commit) =>
                _movedNumber = _entity.CopyToSubqueue(_entity.DeadLetterQueue!, _number, _changed ?? _entity._store[_number].Message);

            public override void Unstore(TransactionCommit commit) => _entity.DeadLetterQueue!.RemoveMessage(_movedNumber);

            public override void Apply(TransactionCommit commit)
            {
                _entity.RemoveMessage(_number);
                _entity.EndLock(_lockToken);
                ReleaseChanged();
            }

            public override void OnCommitted() => _entity.LogDeadLetteredByReceiver(_number);
        }

        /// <summary>Returns or defers the message with changed properties.</summary>
        private sealed class PendingChange(
            MessageEntity entity, Guid lockToken, long number, SettlementKind kind, EncodedMessage changed, SessionLock? held)
            : PendingSettlement(entity, lockToken, number, kind, changed, held)
        {
            // The record with the changed message.
            private StoredMessage _replacement;

            public override void Store(TransactionCommit commit)
            {
                base.Store(commit);
                _replacement = _entity._store[_number].CopyWith(_changed!, _entity._size);
            }

            public override void Unstore(TransactionCommit commit) => _replacement.Release(_entity._size);

            public override void Apply(TransactionCommit commit)
            {
                _entity._store.Replace(_number, _replacement);
                base.Apply(commit);
            }
        }
    }
}
