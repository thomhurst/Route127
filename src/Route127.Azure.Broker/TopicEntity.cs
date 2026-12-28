using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Route127.Azure.Broker;

/// <summary>A topic with its subscriptions, which store its messages. <see cref="TopicPublisher"/> distributes them.</summary>
internal sealed partial class TopicEntity : IMessageEntity, IIdleEntity
{
    // Guards the times, the counts, the sequence numbers, the scheduled messages and the known message ids. The same rules apply as
    // for the lock of a MessageEntity. The lock of one is never held while the other is taken, except for the subqueue of the topic,
    // which has the higher id, and by IdleDeletion, which takes this one first.
    private readonly Lock _lock = new();

    // Changes under the namespace lock, so one internal lock is enough. Lookups take none.
    private readonly ConcurrentDictionary<string, Subscription> _subscriptions =
        new(concurrencyLevel: 1, capacity: 1, StringComparer.OrdinalIgnoreCase);

    private readonly SortedSnapshot<Subscription> _sorted;
    private readonly TopicPublisher _publisher;
    private readonly BrokerClocks _clocks;
    private readonly ILogger _logger;
    private readonly ReasonLog _reasonLog;
    private readonly IMessageRewriter _rewriter;
    private readonly Forwarding _forwarding;

    // Null until a transaction sends a message via this topic.
    private TransferList? _transfers;

    // Created when a message or a client first needs it. Set once, under the lock.
    private volatile MessageEntity? _transferDeadLetterQueue;

    // Null until the first message is scheduled. Set once, under the lock. UpdateTimer reads it after the lock, as in a
    // MessageEntity.
    private TopicSchedule? _schedule;
    private bool _isActivating;
    private volatile EntitySettings _settings;
    private volatile bool _isDeleted;
    private EntityTimes _times;

    // When a client last used the topic itself, in UTC ticks. Each subscription has its own time.
    private long _lastActivity;
    private long _lastSequenceNumber;
    private int _subscriptionCount;
    private int _sqlFilterCount;
    private int _correlationFilterCount;

    /// <summary>Creates a topic without subscriptions.</summary>
    /// <param name="id">The internal id, which gives the order of locks. The subqueue gets the next one.</param>
    /// <param name="settings">The settings.</param>
    /// <param name="clocks">The clocks of the broker.</param>
    /// <param name="rewriter">Changes the properties of messages.</param>
    /// <param name="readers">Creates the readers with which rules look at a message.</param>
    /// <param name="forwarding">Delivers messages to other entities.</param>
    /// <param name="createdTicks">The time of creation, from <see cref="EntityTimes.GetTicks"/>. Passed in, because the caller holds a lock.</param>
    /// <param name="memory">The memory budget of the broker.</param>
    /// <param name="logger">Gets the events of the topic. Must not throw.</param>
    public TopicEntity(
        long id, EntitySettings settings, BrokerClocks clocks, IMessageRewriter rewriter, IMessagePropertyReaderFactory readers,
        Forwarding forwarding, long createdTicks, MemoryBudget memory, ILogger? logger = null)
    {
        Id = id;
        Path = settings.Description.Name;
        Size = new EntitySize(memory);
        _settings = settings;
        _clocks = clocks;
        _rewriter = rewriter;
        _forwarding = forwarding;
        _sorted = new SortedSnapshot<Subscription>(_subscriptions);
        _logger = logger ?? NullLogger.Instance;
        _reasonLog = new ReasonLog(Path, clocks.Connection, _logger);
        _publisher = new TopicPublisher(this, clocks.Broker, rewriter, readers, _reasonLog);
        _times = new EntityTimes(createdTicks);
        _lastActivity = createdTicks;
        if (settings.DuplicateDetectionWindow is { } window)
        {
            Duplicates = new DuplicateDetector(window, clocks.Broker, _lock, memory, forwarding.TimerRetries);
        }
    }

    /// <summary>The internal id. Entity locks are taken in ascending order of it.</summary>
    public long Id { get; }

    public string Path { get; }

    public EntityKind Kind => EntityKind.Topic;

    public ISessionManager? Sessions => null;

    public TimeSpan? IdleTimeout => _settings.IdleTimeout;

    public long PlannedTicks { get; set; }

    /// <summary>The lock of the topic, for <see cref="IdleDeletion"/>, under the same rules.</summary>
    internal Lock SyncRoot => _lock;

    public TopicDescription Description => (TopicDescription)_settings.Description;

    /// <summary>The size limit of one message at this moment, also for the subscriptions.</summary>
    public long MaxMessageSizeInBytes => _settings.MaxMessageSizeInBytes;

    /// <summary>The size limit of all messages at this moment.</summary>
    public long MaxSizeInBytes => _settings.MaxSizeInBytes;

    /// <summary>The longest time-to-live of a message at this moment, also in the subscriptions.</summary>
    public TimeSpan DefaultMessageTimeToLive => _settings.DefaultMessageTimeToLive;

    /// <summary>The size of the scheduled messages, and of what the subscriptions and the subqueue hold.</summary>
    public EntitySize Size { get; }

    /// <summary>Null when the topic does not look for duplicates. Whether it does never changes.</summary>
    public DuplicateDetector? Duplicates { get; }

    /// <summary>The number of scheduled messages and times that fit without new memory, for tests.</summary>
    internal (int Messages, int Times) ScheduleCapacity
    {
        get { lock (_lock) { return _schedule?.Capacity ?? default; } }
    }

    /// <summary>The subscriptions at this moment, sorted by name.</summary>
    public IReadOnlyList<Subscription> Subscriptions => _sorted.Get();

    public BrokerResult<long> GetSendLimit()
    {
        // One read, so that the status and the limit belong together.
        var settings = _settings;
        var error = _isDeleted ? EntityErrors.NotFound(Path) : settings.CanSend ? default : EntityErrors.Disabled(Path);

        return new BrokerResult<long>(error, error.IsSuccess ? settings.MaxMessageSizeInBytes : 0);
    }

    public SendResult Enqueue(EncodedMessage message, in SendOptions options, IBrokerTransaction? transaction = null)
    {
        ArgumentNullException.ThrowIfNull(message);

        return transaction is null
            ? Enqueue(message, options, MessageEntity.GetReceived(message))
            : EnqueueInTransaction(message, options, transaction);
    }

    /// <summary>Publishes a message that another entity forwards, under the same conditions as one from a client.</summary>
    internal BrokerError EnqueueForwarded(EncodedMessage message, in SendOptions options, in ForwardedValues forwarded) =>
        Enqueue(message, options, forwarded).Error;

    private SendResult Enqueue(EncodedMessage message, in SendOptions options, in ForwardedValues forwarded)
    {
        long number = 0;
        var error = _publisher.Publish([new EnqueueItem(message, options)], new Span<long>(ref number), forwarded);

        return new SendResult(error, number);
    }

    public BrokerError EnqueueBatch(ReadOnlySpan<EnqueueItem> items, Span<long> sequenceNumbers, IBrokerTransaction? transaction = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(sequenceNumbers.Length, items.Length);
        foreach (ref readonly var item in items)
        {
            ArgumentNullException.ThrowIfNull(item.Message, nameof(items));
        }

        return transaction is null
            ? _publisher.Publish(items, sequenceNumbers, ForwardedValues.ForReceived(items))
            : PendingSends.Send(this, items, sequenceNumbers, transaction, GetNow());
    }

    public BrokerError CancelScheduled(ReadOnlySpan<long> sequenceNumbers, IBrokerTransaction? transaction = null)
    {
        if (transaction is not null)
        {
            return PendingCancel.Cancel(this, sequenceNumbers, transaction, GetNow());
        }

        var error = ScheduleTracker.CheckCancel(sequenceNumbers);
        lock (_lock)
        {
            var stateError = CheckCanSend();
            error = stateError.IsSuccess ? error : stateError;
            if (error.IsSuccess)
            {
                error = _schedule?.Cancel(sequenceNumbers) ?? new BrokerError(BrokerErrorCode.MessageNotFound);
            }
        }

        _schedule?.UpdateTimer();
        return error;
    }

    public BrokerResult<IConsumer> AddConsumer(IDeliverySink sink, in ConsumerOptions options) => new(RefuseReceive(), null);

    public BrokerError Settle(Guid lockToken, in Settlement settlement, IBrokerTransaction? transaction = null) => RefuseReceive();

    public BrokerResult<DateTimeOffset> RenewLock(Guid lockToken) => new(RefuseReceive(), default);

    public BrokerResult<int> Peek(long fromSequenceNumber, string? sessionId, Span<OutgoingDelivery> destination) =>
        new(RefuseReceive(), 0);

    public BrokerResult<int> ReceiveBySequenceNumber(
        ReadOnlySpan<long> sequenceNumbers, ReceiveMode mode, string? sessionId, Span<OutgoingDelivery> destination) =>
        new(RefuseReceive(), 0);

    public BrokerResult<int> DeleteMessages(int maxCount, DateTimeOffset enqueuedBefore, string? sessionId) => new(RefuseReceive(), 0);

    /// <summary>Checks that the topic exists and that its status lets messages in. Takes no lock.</summary>
    public BrokerError CheckCanSend() =>
        _isDeleted ? EntityErrors.NotFound(Path) : _settings.CanSend ? default : EntityErrors.Disabled(Path);

    /// <summary>
    /// Finds the messages whose ids the topic knows already, so that no rules are evaluated for them. Remembers nothing, because
    /// the send can still fail. Called without a lock.
    /// </summary>
    /// <param name="items">The messages, in order.</param>
    /// <param name="isDuplicate">One value per message. Receives true for a duplicate. A message that has it already is skipped.</param>
    /// <param name="now">The time in UTC ticks.</param>
    public void FindDuplicates(ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, long now)
    {
        if (Duplicates is null)
        {
            return;
        }

        lock (_lock)
        {
            Duplicates.Find(items, isDuplicate, now);
        }
    }

    /// <summary>
    /// Accepts messages whose copies are ready to be stored, which counts as an access, and holds the scheduled ones. A refusal uses no
    /// sequence number and remembers no message id, and so does an exception when there is no memory. A duplicate is accepted too, and its
    /// number then belongs to no message.
    /// </summary>
    /// <param name="items">The messages, in order.</param>
    /// <param name="isDuplicate">
    /// The result of <see cref="FindDuplicates"/>. Receives true for a message that has become a duplicate since then, also
    /// when the messages are refused.
    /// </param>
    /// <param name="sentAt">The time in UTC ticks that decides which messages are scheduled. See <see cref="TopicPublisher.IsHeld"/>.</param>
    /// <param name="now">The time in UTC ticks. Passed in, because the clock must not be read under the lock.</param>
    /// <param name="forwarded">What the messages bring from another entity.</param>
    /// <param name="credit">What is left of the credit of a forwarded message: see <see cref="ForwardedValues.Credit"/>. Otherwise null.</param>
    /// <param name="firstNumber">The number of the first message. The others follow it.</param>
    public BrokerError Accept(
        ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, long sentAt, long now, in ForwardedValues forwarded, ForwardingCredit? credit,
        out long firstNumber)
    {
        lock (_lock)
        {
            // Checked again, because evaluating the rules took time.
            var error = CheckCanSend();
            var idPosition = Duplicates?.NextPosition ?? 0;
            if (error.IsSuccess && Duplicates is not null)
            {
                error = Duplicates.Add(items, isDuplicate, now, credit, isReserved: false, out _);
            }

            firstNumber = _lastSequenceNumber + 1;
            if (error.IsSuccess)
            {
                var count = 0;
                try
                {
                    for (; count < items.Length; count++)
                    {
                        if (!isDuplicate[count] && TopicPublisher.IsHeld(items[count], sentAt))
                        {
                            HoldScheduled(firstNumber + count, items[count], forwarded);
                        }
                    }
                }
                catch (OutOfMemoryException)
                {
                    while (count-- > 0)
                    {
                        if (!isDuplicate[count] && TopicPublisher.IsHeld(items[count], sentAt))
                        {
                            RemoveHeld(firstNumber + count, items[count], forwarded.AreChunksHeld);
                        }
                    }

                    Duplicates?.Undo(idPosition, isReserved: false);
                    throw;
                }

                _lastSequenceNumber += items.Length;
                _times.MarkAccessed(EntityTimes.ToMilliseconds(now));
                RecordActivity(now);
                Size.Memory.RecordTraffic();
            }

            return error;
        }
    }

    /// <summary>Holds a message until its scheduled time. Its size is reserved. Called under the lock.</summary>
    private void HoldScheduled(long number, in EnqueueItem item, in ForwardedValues forwarded)
    {
        _schedule ??= new TopicSchedule(_clocks.Broker, Size, ActivateScheduled, _forwarding.TimerRetries);
        _schedule.Add(number, item, forwarded.HopCount, areChunksReserved: !forwarded.AreChunksHeld);
    }

    /// <summary>
    /// Returns when a client last used the topic, its subqueue or one of its subscriptions, because using a subscription uses its topic.
    /// </summary>
    /// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-expiration#idleness</remarks>
    public long GetLastActivity(long now)
    {
        long last;
        lock (_lock)
        {
            if (_transfers is { Waiting.Count: > 0 })
            {
                // They would be lost with the topic.
                return now;
            }

            last = _lastActivity;
        }

        last = Math.Max(last, _transferDeadLetterQueue?.GetOwnActivity(now) ?? 0);

        foreach (var subscription in Subscriptions)
        {
            last = Math.Max(last, subscription.Entity.GetLastActivity(now));
        }

        return last;
    }

    /// <summary>Counts a send that ends with this error, and logs when the topic is full. Called without a lock.</summary>
    public void RecordRefusal(BrokerErrorCode code) => Size.RecordRefusal(code, Path, MaxSizeInBytes, _clocks.Connection, _logger);

    /// <summary>Passes changes to the timers. Called without any broker lock.</summary>
    public void UpdateTimer()
    {
        Duplicates?.UpdateTimer();
        _schedule?.UpdateTimer();
        _transfers?.UpdateTimer();
        _transferDeadLetterQueue?.UpdateTimers();
    }

    /// <inheritdoc cref="MessageEntity.CreatedTransferDeadLetterQueue"/>
    internal MessageEntity? CreatedTransferDeadLetterQueue => _transferDeadLetterQueue;

    /// <summary>
    /// Returns the subqueue for messages that could not be sent via this topic, and creates it when it is first needed. Null when
    /// the topic was deleted. Called without a lock.
    /// </summary>
    public MessageEntity? GetTransferDeadLetterQueue()
    {
        if (_transferDeadLetterQueue is { } existing)
        {
            return existing;
        }

        lock (_lock)
        {
            return _isDeleted
                ? null
                : _transferDeadLetterQueue ??= MessageEntity.CreateTransferDeadLetterQueue(
                    this, _clocks, _rewriter, _forwarding, _times.CreatedAt.UtcTicks, _logger);
        }
    }

    /// <inheritdoc cref="MessageEntity.Transfers"/>
    internal TransferList Transfers =>
        _transfers ??= new TransferList(Size, _forwarding, _lock, Path, _reasonLog, GetTransferDeadLetterQueue);

    /// <inheritdoc cref="MessageEntity.AddTransfer"/>
    public BrokerError AddTransfer(string destination, EncodedMessage message, in SendOptions options)
    {
        lock (_lock)
        {
            var error = CheckCanSend();
            if (error.IsSuccess)
            {
                Transfers.Add(destination, message, options);
                Size.Memory.RecordTraffic();
            }

            return error;
        }
    }

    /// <summary>
    /// Removes the expired messages of all subscriptions, to make room for others. Returns whether there were any. Called without
    /// a lock.
    /// </summary>
    public bool RemoveExpired()
    {
        var hasRemoved = false;
        foreach (var subscription in Subscriptions)
        {
            hasRemoved |= subscription.Entity.RemoveExpired();
        }

        return hasRemoved;
    }

    /// <summary>Finds a subscription. Takes no lock and does not allocate.</summary>
    public bool TryGetSubscription(ReadOnlySpan<char> name, [NotNullWhen(true)] out Subscription? subscription) =>
        _subscriptions.GetAlternateLookup<ReadOnlySpan<char>>().TryGetValue(name, out subscription);

    /// <summary>Checks that there is room for one more subscription. Called under the namespace lock.</summary>
    public BrokerError CheckSubscriptionLimit() => _subscriptions.Count < EntityLimits.SubscriptionsPerTopic
        ? default
        : EntityErrors.LimitReached($"The topic '{Path}'", EntityLimits.SubscriptionsPerTopic, "subscriptions");

    /// <summary>Checks that there is room for the filter of a new or changed rule. Called under the namespace lock.</summary>
    /// <param name="removed">The rule that it replaces, or null.</param>
    /// <param name="added">The rule.</param>
    public BrokerError CheckFilterLimit(StoredRule? removed, StoredRule added)
    {
        var isCorrelation = IsCorrelation(added);
        if (removed is not null && IsCorrelation(removed) == isCorrelation)
        {
            return default;
        }

        // The counts change only under the namespace lock, so they can be read without the lock of the topic.
        var (count, limit, items) = isCorrelation
            ? (_correlationFilterCount, EntityLimits.CorrelationFiltersPerTopic, "correlation filters")
            : (_sqlFilterCount, EntityLimits.SqlFiltersPerTopic, "SQL filters");

        return count < limit ? default : EntityErrors.LimitReached($"The topic '{Path}'", limit, items);
    }

    /// <summary>
    /// Adds a complete subscription, which counts as an access. The name must be free. Called under the namespace lock.
    /// </summary>
    public void AddSubscription(Subscription subscription, long nowTicks)
    {
        lock (_lock)
        {
            _times.MarkAccessed(nowTicks);
            RecordActivity(nowTicks);
            _subscriptionCount++;
            foreach (var rule in subscription.Rules)
            {
                CountFilter(rule, 1);
            }
        }

        _subscriptions[subscription.Description.Name] = subscription;
        _sorted.Invalidate();
    }

    /// <summary>Removes a subscription of this topic and deletes it. Called under the namespace lock.</summary>
    /// <param name="entity">The entity of the subscription.</param>
    /// <param name="lastActivity">
    /// The last use that the caller knows of, which counts for the topic. For a deletion by a client, that is the deletion.
    /// </param>
    public DeletedEntities DeleteSubscription(MessageEntity entity, long lastActivity)
    {
        if (!TryGetSubscription(((SubscriptionDescription)entity.Description).Name, out var subscription))
        {
            throw new ArgumentException("The subscription does not belong to this topic.", nameof(entity));
        }

        _subscriptions.TryRemove(subscription.Description.Name, out _);
        _sorted.Invalidate();

        // First, because a client can use the subscription until then, also after the caller has read the clock.
        var deleted = entity.Delete();
        lastActivity = Math.Max(lastActivity, entity.GetLastActivity(lastActivity));
        lock (_lock)
        {
            RecordActivity(lastActivity);
            _subscriptionCount--;
            foreach (var rule in subscription.Rules)
            {
                CountFilter(rule, -1);
            }
        }

        return new DeletedEntities(null, ClosedConsumers.None, [deleted]);
    }

    /// <summary>Counts the filter of a changed rule in one step. Called under the namespace lock.</summary>
    /// <param name="removed">The rule that is gone, or null.</param>
    /// <param name="added">The rule that is new, or null.</param>
    public void OnRuleChanged(StoredRule? removed, StoredRule? added)
    {
        lock (_lock)
        {
            CountFilter(removed, -1);
            CountFilter(added, 1);
        }
    }

    /// <summary>Replaces the settings. Called under the namespace lock, and followed by <see cref="UpdateTimer"/>.</summary>
    public void Update(EntitySettings settings, long nowTicks)
    {
        lock (_lock)
        {
            _settings = settings;
            _times.MarkUpdated(nowTicks);
            RecordActivity(nowTicks);
            if (settings.DuplicateDetectionWindow is { } window)
            {
                Duplicates?.SetWindow(window, nowTicks);
            }
        }
    }

    /// <summary>
    /// Makes every later operation fail. The subscriptions are deleted one by one. Called under the namespace lock, and followed
    /// by <see cref="UpdateTimer"/>.
    /// </summary>
    /// <returns>The consumers that its subqueue had.</returns>
    public ClosedConsumers Delete()
    {
        // Under the lock, so that no message is accepted afterwards.
        lock (_lock)
        {
            _isDeleted = true;
            Duplicates?.Clear();
            _schedule?.Clear();
            _transfers?.Clear();
        }

        return _transferDeadLetterQueue?.Clear() ?? ClosedConsumers.None;
    }

    /// <summary>Returns the counts and times, or null when the topic was deleted.</summary>
    public EntityRuntimeInfo? GetRuntimeInfo()
    {
        lock (_lock)
        {
            if (_isDeleted)
            {
                return null;
            }

            // Its subscriptions count the messages, except the scheduled ones:
            // https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-counters.
            // Those that are sent via the topic belong to no subscription.
            var (waitingCount, _) = _transfers?.Waiting ?? default;

            // The size of both is part of that of the topic already.
            var (failedCount, _) = _transferDeadLetterQueue?.GetContent() ?? default;

            return new EntityRuntimeInfo(
                0, 0, _schedule?.Count ?? 0, waitingCount, failedCount, Size.Bytes - Size.PendingBytes, _subscriptionCount, _times.CreatedAt,
                _times.UpdatedAt, _times.AccessedAt, _sqlFilterCount, _correlationFilterCount);
        }
    }

    /// <summary>
    /// Returns the counts for metrics. A topic only holds scheduled messages and those in its subqueue: its subscriptions have the
    /// others. Takes no lock, so that reading metrics never delays messages.
    /// </summary>
    internal EntityMessageCounts GetMessageCounts() =>
        new(Path, 0, Volatile.Read(ref _schedule)?.Count ?? 0, 0, _transferDeadLetterQueue?.GetStoredCount() ?? 0);

    /// <summary>Gives every scheduled message whose time has come to the subscriptions. The callback of the timer.</summary>
    /// <remarks>
    /// The messages that were taken are lost when there is no memory: https://github.com/thomhurst/Route127/issues/464.
    /// The status of the topic does not matter, because the messages were accepted before. The rules are evaluated between two
    /// locks. A cancel in that time can set the timer, so it can ring again: that call leaves its messages to this one, since two
    /// at once would mix up the order.
    /// </remarks>
    private void ActivateScheduled()
    {
        lock (_lock)
        {
            if (_isActivating)
            {
                return;
            }

            _isActivating = true;
        }

        var isEnded = false;
        var hasMemory = true;
        try
        {
            var due = new DueMessages();
            while (TakeDue(due))
            {
                _publisher.PublishDue(due);
                due.Clear();
            }

            isEnded = true;
        }
        catch (OutOfMemoryException)
        {
            hasMemory = false;
            throw;
        }
        finally
        {
            if (!isEnded)
            {
                AbandonActivation(restartsTimer: hasMemory);
            }

            UpdateTimer();
        }
    }

    /// <summary>
    /// Lets the timer start another activation after an exception. Not for an activation that ended: <see cref="TakeDue"/> has told that
    /// already, and the next one can be running.
    /// </summary>
    /// <param name="restartsTimer">False when there was no memory, because the timer then rings again by itself, after a while.</param>
    private void AbandonActivation(bool restartsTimer)
    {
        lock (_lock)
        {
            _isActivating = false;
            if (restartsTimer)
            {
                _schedule!.RestartTimer();
            }
        }
    }

    /// <summary>
    /// Takes the next group of due messages, which cannot be cancelled afterwards. Each gets a new number, as in a queue. Without
    /// any, the activation ends, under the same lock that saw that there is none.
    /// </summary>
    private bool TakeDue(DueMessages due)
    {
        var now = _clocks.Broker.GetUtcNow().UtcTicks;
        lock (_lock)
        {
            _isActivating = _schedule!.TakeDue(now, due);
            due.FirstNumber = _lastSequenceNumber + 1;
            _lastSequenceNumber += due.Count;

            return _isActivating;
        }
    }

    private void RecordActivity(long now) => _lastActivity = Math.Max(_lastActivity, now);

    // The service counts the filters that match everything or nothing as SQL filters.
    private static bool IsCorrelation(StoredRule rule) => rule.Description.Filter is CorrelationFilter;

    private void CountFilter(StoredRule? rule, int change)
    {
        if (rule is null)
        {
            return;
        }

        if (IsCorrelation(rule))
        {
            _correlationFilterCount += change;
        }
        else
        {
            _sqlFilterCount += change;
        }
    }

    private BrokerError RefuseReceive() =>
        Refuse(BrokerErrorCode.NotAllowed, "A topic has no messages to receive. Use one of its subscriptions.");

    private BrokerError Refuse(BrokerErrorCode code, string detail) =>
        _isDeleted ? EntityErrors.NotFound(Path) : new BrokerError(code, detail);
}
