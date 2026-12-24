namespace Route127.Azure.Broker;

/// <content>What a <see cref="BrokerTransaction"/> does to the topic.</content>
internal sealed partial class TopicEntity : ITransactionTarget
{
    /// <inheritdoc/>
    public object TransactionGroup => this;

    public string TransactionPath => Path;

    Lock ITransactionTarget.SyncRoot => _lock;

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

    BrokerError ITransactionTarget.CheckOptions(in SendOptions options) => TopicPublisher.CheckOptions(options);

    BrokerError ITransactionTarget.TryReserve(long bytes, long overhead, ForwardingCredit? credit)
    {
        var error = Size.TryReserve(bytes, overhead, MaxSizeInBytes, credit);
        while (!error.IsSuccess && RemoveExpired())
        {
            error = Size.TryReserve(bytes, overhead, MaxSizeInBytes, credit);
        }

        return _publisher.Refuse(error);
    }

    // Each subscription decides about its copy at the commit.
    EncodedMessage ITransactionTarget.Prepare(EncodedMessage message, bool isScheduled) => message;

    long ITransactionTarget.GetOverhead(in EnqueueItem item, bool isScheduled) =>
        TopicSchedule.GetOverhead(item.Options.SessionId) + item.Message.GetChunkOverhead(withChunks: true);

    long ITransactionTarget.ReserveNumber() => ++_lastSequenceNumber;

    bool ITransactionTarget.IsScheduled(long number) => _schedule is not null && _schedule.Contains(number);

    void ITransactionTarget.RemoveScheduled(ReadOnlySpan<long> numbers) => _schedule!.Cancel(numbers);

    void ITransactionTarget.RecordActivity(long now) => RecordActivity(now);

    TransferList ITransactionTarget.Transfers => Transfers;

    PendingSends ITransactionTarget.CreateSends() => new TopicSends(this);

    void ITransactionTarget.Include(TransactionCommit commit) => commit.Include(this);

    private long GetNow() => _clocks.Broker.GetUtcNow().UtcTicks;

    private SendResult EnqueueInTransaction(EncodedMessage message, in SendOptions options, IBrokerTransaction transaction)
    {
        long number = 0;
        var error = PendingSends.Send(
            this, [new EnqueueItem(message, options)], new Span<long>(ref number), transaction, GetNow());

        return new SendResult(error, number);
    }

    /// <summary>
    /// Holds scheduled messages, except the duplicates, or none when there is no memory. Called under the lock.
    /// </summary>
    private void HoldAllScheduled(
        ReadOnlySpan<EnqueueItem> items, ReadOnlySpan<long> numbers, ReadOnlySpan<bool> isDuplicate)
    {
        var count = 0;
        try
        {
            for (; count < items.Length; count++)
            {
                if (!isDuplicate[count])
                {
                    HoldScheduled(numbers[count], items[count], forwarded: default);
                }
            }
        }
        catch (OutOfMemoryException)
        {
            RemoveHeld(items[..count], numbers, isDuplicate);
            throw;
        }
    }

    /// <summary>
    /// Undoes <see cref="HoldAllScheduled"/>. What was reserved for the messages belongs to the caller again. Needs no memory. Called under
    /// the same hold of the lock.
    /// </summary>
    private void RemoveHeld(
        ReadOnlySpan<EnqueueItem> items, ReadOnlySpan<long> numbers, ReadOnlySpan<bool> isDuplicate)
    {
        for (var i = 0; i < items.Length; i++)
        {
            if (!isDuplicate[i])
            {
                RemoveHeld(numbers[i], items[i], areChunksHeld: false);
            }
        }
    }

    /// <summary>
    /// Undoes <see cref="HoldScheduled"/>. What was reserved for the message belongs to the caller again. Needs no memory. Called under the
    /// same hold of the lock.
    /// </summary>
    private void RemoveHeld(long number, in EnqueueItem item, bool areChunksHeld)
    {
        // Removing it gives this back.
        Size.Add(
            item.Message.Length,
            TopicSchedule.GetOverhead(item.Options.SessionId) + item.Message.GetChunkOverhead(withChunks: !areChunksHeld));
        _schedule!.Cancel(new ReadOnlySpan<long>(in number));
    }

    /// <summary>Records that a commit has sent messages, which counts as an access. Called under the lock.</summary>
    private void RecordSent(long now)
    {
        _times.MarkAccessed(EntityTimes.ToMilliseconds(now));
        RecordActivity(now);
        Size.Memory.RecordTraffic();
    }

    /// <summary>The messages that a transaction sends to the topic. The rules at the time of the commit apply.</summary>
    private sealed class TopicSends(TopicEntity topic) : PendingSends(topic)
    {
        private TopicPublisher.Prepared? _prepared;

        public override void Prepare(long now)
        {
            if (Immediate.Length > 0)
            {
                // Set first, because it has the reservation, also after an exception.
                _prepared = topic._publisher.StartPrepared(ImmediateCharge.Bytes, ImmediateCharge.Overhead);
                _prepared.Collect(Immediate);
            }
        }

        protected override void IncludeOthers(TransactionCommit commit) => _prepared?.Include(commit);

        protected override void StoreMessages(
            ReadOnlySpan<bool> isImmediateDuplicate, ReadOnlySpan<bool> isScheduledDuplicate, TransactionCommit commit)
        {
            topic.HoldAllScheduled(Scheduled, ScheduledNumbers, isScheduledDuplicate);
            try
            {
                _prepared?.Store(isImmediateDuplicate, topic._lastSequenceNumber + 1, commit.Now);
            }
            catch
            {
                topic.RemoveHeld(Scheduled, ScheduledNumbers, isScheduledDuplicate);
                throw;
            }

            topic._lastSequenceNumber += isImmediateDuplicate.Length;
        }

        protected override void RemoveMessages(ReadOnlySpan<bool> isImmediateDuplicate, ReadOnlySpan<bool> isScheduledDuplicate)
        {
            _prepared?.Unstore(isImmediateDuplicate);
            topic.RemoveHeld(Scheduled, ScheduledNumbers, isScheduledDuplicate);
        }

        protected override void ApplyMessages(ReadOnlySpan<bool> isImmediateDuplicate, TransactionCommit commit)
        {
            _prepared?.Apply(isImmediateDuplicate, commit);
            topic.RecordSent(commit.Now);
        }

        protected override void ReleaseImmediate()
        {
            if (_prepared is null)
            {
                base.ReleaseImmediate();
            }
            else
            {
                _prepared.Release();
            }
        }
    }
}
