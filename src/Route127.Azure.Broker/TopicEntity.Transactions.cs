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

    // Each copy adds its record at the commit.
    long ITransactionTarget.GetSize(EncodedMessage message) => message.Length;

    long ITransactionTarget.GetOverhead(in EnqueueItem item, bool isScheduled) =>
        TopicSchedule.GetOverhead(item.Options.SessionId) + item.Message.GetChunkOverhead(withChunks: true);

    long ITransactionTarget.ReserveNumber() => ++_lastSequenceNumber;

    bool ITransactionTarget.IsScheduled(long number) => _schedule is not null && _schedule.Contains(number);

    void ITransactionTarget.RemoveScheduled(ReadOnlySpan<long> numbers) => _schedule!.Cancel(numbers);

    void ITransactionTarget.RecordActivity(long now) => RecordActivity(now);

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

        protected override void StoreImmediate(TransactionCommit commit)
        {
            var isDuplicate = RememberIds(Immediate, commit.Now);
            var firstNumber = topic._lastSequenceNumber + 1;
            topic._lastSequenceNumber += isDuplicate.Length;
            _prepared!.Store(isDuplicate, firstNumber, commit);
            topic.RecordSent(commit.Now);
        }

        protected override void StoreScheduled(ReadOnlySpan<bool> isDuplicate, TransactionCommit commit)
        {
            for (var i = 0; i < isDuplicate.Length; i++)
            {
                if (!isDuplicate[i])
                {
                    topic.HoldScheduled(ScheduledNumbers[i], Scheduled[i], forwarded: default);
                }
            }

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
