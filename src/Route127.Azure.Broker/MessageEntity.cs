using System.Diagnostics;

namespace Route127.Azure.Broker;

/// <summary>
/// An entity that stores messages: a queue, a subscription or a subqueue. Coordinates the store and the consumers under one
/// lock.
/// </summary>
/// <remarks>
/// Between two calls, either no message is ready or no consumer is waiting. Whatever changes one of them therefore ends with
/// <see cref="Dispatch"/>.
/// </remarks>
internal sealed class MessageEntity : IMessageEntity
{
    // How many locks that ended are handled before other threads get a turn.
    private const int ExpiryGroupSize = 64;

    // Guards the store, the message locks, the waiting consumers and the state of every consumer. While it is held: no
    // await, I/O, logging, filter evaluation or message rewriting, no calls to a clock or timer, and no calls to other code
    // except IDeliverySink.TryDeliver and IDeliverySink.OnDrained. Those two only append to an outbox, so the order on the
    // wire is the order of the queue. See "Threads and locks" in docs/architecture.md for the order of locks.
    private readonly Lock _lock = new();

    // Nothing limits what it holds yet. The size limit of the entity and the memory budget of the broker are
    // https://github.com/thomhurst/Route127/issues/24.
    private MessageStore _store = new();
    private readonly WaitingConsumers _waiting = new();

    // Every consumer that is not closed, also those without credit, so that they can be closed with the entity.
    private readonly HashSet<Consumer> _consumers = [];
    private readonly LockTracker _locks;
    private readonly TimeProvider _clock;
    private readonly IMessageRewriter _rewriter;

    // For a subqueue: the entity that it belongs to and whose settings it uses.
    private readonly MessageEntity? _parent;

    // Written under the lock. Volatile, so that a description can be read without it.
    private volatile EntitySettings _settings;
    private EntityTimes _times;
    private bool _isDeleted;

    /// <summary>Creates an empty queue or subscription, with its dead-letter subqueue.</summary>
    /// <param name="id">The internal id, which gives the order of locks. The subqueue gets the next one.</param>
    /// <param name="path">The path.</param>
    /// <param name="kind">Queue or subscription.</param>
    /// <param name="settings">The settings.</param>
    /// <param name="clocks">The clocks of the broker.</param>
    /// <param name="rewriter">Changes the properties of messages.</param>
    /// <param name="createdTicks">The time of creation, from <see cref="EntityTimes.GetTicks"/>. Passed in, because the caller holds a lock.</param>
    public MessageEntity(
        long id, string path, EntityKind kind, EntitySettings settings, BrokerClocks clocks, IMessageRewriter rewriter, long createdTicks)
        : this(id, path, kind, settings, clocks, rewriter, createdTicks, parent: null)
    {
        if (kind is not (EntityKind.Queue or EntityKind.Subscription))
        {
            throw new ArgumentOutOfRangeException(
                nameof(kind), kind, "A topic does not store messages, and a subqueue is created with its parent.");
        }

        DeadLetterQueue = new MessageEntity(
            id + 1, path + "/$DeadLetterQueue", EntityKind.DeadLetterQueue, settings, clocks, rewriter, createdTicks, parent: this);
    }

    private MessageEntity(
        long id, string path, EntityKind kind, EntitySettings settings, BrokerClocks clocks, IMessageRewriter rewriter, long createdTicks,
        MessageEntity? parent)
    {
        Id = id;
        Path = path;
        Kind = kind;
        _clock = clocks.Broker;
        _settings = settings;
        _rewriter = rewriter;
        _parent = parent;
        _locks = new LockTracker(_clock, ExpireLocks);
        _times = new EntityTimes(createdTicks);
        if (kind == EntityKind.Subscription)
        {
            _times.StartAccessedAtCreation();
        }
    }

    /// <summary>The internal id. Entity locks are taken in ascending order of it.</summary>
    public long Id { get; }

    public string Path { get; }

    public EntityKind Kind { get; }

    public ISessionManager? Sessions => null;

    /// <summary>The dead-letter subqueue. Null for a subqueue, because its messages stay until a client removes them.</summary>
    public MessageEntity? DeadLetterQueue { get; }

    /// <summary>The description at this moment, with every value set. For a subqueue: that of its parent.</summary>
    public EntityDescription Description => Settings.Description;

    /// <summary>The encoded size of all stored messages, without the overhead of storing them.</summary>
    public long SizeInBytes
    {
        get { lock (_lock) { return _store.SizeInBytes; } }
    }

    // A new lock duration applies to locks that are taken or renewed later, and a new maximum delivery count to the next failed
    // delivery. A subqueue has no settings of its own.
    private EntitySettings Settings => (_parent ?? this)._settings;

    /// <summary>The number of store segments in memory, for tests.</summary>
    internal int SegmentCount
    {
        get { lock (_lock) { return _store.SegmentCount; } }
    }

    /// <summary>The number of locked messages and of entries for the ends of their locks, for tests.</summary>
    internal (int Locks, int Entries) LockCounts
    {
        get { lock (_lock) { return (_locks.Count, _locks.EntryCount); } }
    }

    public SendResult Enqueue(EncodedMessage message, in SendOptions options, IBrokerTransaction? transaction = null)
    {
        ArgumentNullException.ThrowIfNull(message);
        var error = CheckSend(options, transaction);
        var now = GetNow();
        long number;
        lock (_lock)
        {
            // The state of the entity comes first: a deleted one does not exist, whatever the message asks for.
            var stateError = CheckCanSend();
            if (!stateError.IsSuccess || !error.IsSuccess)
            {
                return new SendResult(stateError.IsSuccess ? error : stateError, 0);
            }

            number = _store.Add(message, EntityTimes.ToMilliseconds(now), StoredState.Ready);
            DispatchSent(now);
        }

        _locks.UpdateTimer();
        return new SendResult(default, number);
    }

    public BrokerError EnqueueBatch(ReadOnlySpan<EnqueueItem> items, Span<long> sequenceNumbers, IBrokerTransaction? transaction = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(sequenceNumbers.Length, items.Length);

        // Check everything first, so that a refused batch stores nothing and uses no sequence number.
        var error = default(BrokerError);
        foreach (ref readonly var item in items)
        {
            ArgumentNullException.ThrowIfNull(item.Message, nameof(items));
            if (error.IsSuccess)
            {
                error = CheckSend(item.Options, transaction);
            }
        }

        var now = GetNow();
        var enqueuedTicks = EntityTimes.ToMilliseconds(now);
        lock (_lock)
        {
            var stateError = CheckCanSend();
            if (!stateError.IsSuccess || !error.IsSuccess)
            {
                return stateError.IsSuccess ? error : stateError;
            }

            for (var i = 0; i < items.Length; i++)
            {
                sequenceNumbers[i] = _store.Add(items[i].Message, enqueuedTicks, StoredState.Ready);
            }

            DispatchSent(now);
        }

        _locks.UpdateTimer();
        return default;
    }

    public BrokerResult<IConsumer> AddConsumer(IDeliverySink sink, in ConsumerOptions options)
    {
        ArgumentNullException.ThrowIfNull(sink);

        var consumer = new Consumer(this, sink, options.Mode);
        lock (_lock)
        {
            var error = CheckCanReceive();
            if (error.IsSuccess && _parent is null && _settings.RequiresSession)
            {
                // Without this, the consumer would get messages of every session.
                // https://github.com/thomhurst/Route127/issues/19
                error = NotSupported("Receiving from an entity that requires sessions");
            }
            else if (error.IsSuccess && options.Session is not null)
            {
                error = new BrokerError(BrokerErrorCode.NotAllowed, "The entity does not require sessions.");
            }

            if (!error.IsSuccess)
            {
                return new BrokerResult<IConsumer>(error, null);
            }

            _consumers.Add(consumer);
        }

        return new BrokerResult<IConsumer>(default, consumer);
    }

    public BrokerResult<int> Peek(long fromSequenceNumber, string? sessionId, Span<OutgoingDelivery> destination)
    {
        lock (_lock)
        {
            var error = CheckCanReceive();
            if (error.IsSuccess && sessionId is not null)
            {
                error = NotSupported("Peeking at the messages of one session");
            }

            if (!error.IsSuccess)
            {
                return new BrokerResult<int>(error, 0);
            }

            return new BrokerResult<int>(default, PeekScan.Read(_store, fromSequenceNumber, destination));
        }
    }

    public BrokerError CancelScheduled(ReadOnlySpan<long> sequenceNumbers, IBrokerTransaction? transaction = null) =>
        RefuseUnsupported("Cancelling scheduled messages");

    public SendResult EnqueueTransfer(string destinationPath, EncodedMessage message, in SendOptions options, IBrokerTransaction transaction) =>
        new(RefuseUnsupported("Sending via another entity"), 0);

    public BrokerError Settle(Guid lockToken, in Settlement settlement, IBrokerTransaction? transaction = null)
    {
        // The lock token identifies the message, so SessionId is not needed here.
        var error = CheckSettle(settlement, transaction);
        if (!error.IsSuccess)
        {
            return Refuse(error);
        }

        EncodedMessage? changed = null;
        if (GetChanges(settlement) is { } changes)
        {
            error = TryRead(lockToken, settlement.Kind, out var original);
            if (!error.IsSuccess)
            {
                return error;
            }

            changed = _rewriter.Apply(original!, changes);
        }

        var now = GetNow();
        ExhaustedMessage? exhausted;
        lock (_lock)
        {
            error = Validate(lockToken, settlement.Kind, now, out var number, out exhausted);
            if (error.IsSuccess)
            {
                exhausted = Apply(lockToken, number, settlement.Kind, changed, now);
            }
        }

        FinishSettlement(exhausted);
        return error;
    }

    public BrokerResult<DateTimeOffset> RenewLock(Guid lockToken)
    {
        var now = GetNow();
        var end = now + Settings.LockDuration.Ticks;
        BrokerError error;
        ExhaustedMessage? exhausted;
        lock (_lock)
        {
            error = ValidateLock(lockToken, now, out _, out exhausted);
            if (error.IsSuccess)
            {
                _locks.Renew(lockToken, end);
            }
        }

        FinishSettlement(exhausted);
        return new BrokerResult<DateTimeOffset>(error, error.IsSuccess ? new DateTimeOffset(end, TimeSpan.Zero) : default);
    }

    public BrokerResult<int> ReceiveBySequenceNumber(
        ReadOnlySpan<long> sequenceNumbers, ReceiveMode mode, string? sessionId, Span<OutgoingDelivery> destination) =>
        new(RefuseUnsupported("Receiving by sequence number"), 0);

    public BrokerResult<int> DeleteMessages(int maxCount, DateTimeOffset enqueuedBefore, string? sessionId) =>
        new(RefuseUnsupported("Deleting messages"), 0);

    /// <summary>
    /// Replaces the settings of a queue or subscription. Messages, their locks and consumers stay, except that the consumers are
    /// removed when the new status does not let them receive. Those of the subqueue always stay. Called under the namespace
    /// lock, so the caller reads the clock before it.
    /// </summary>
    internal ClosedConsumers Update(EntitySettings settings, long nowTicks)
    {
        lock (_lock)
        {
            _settings = settings;
            _times.MarkUpdated(nowTicks);

            return settings.CanReceive ? new ClosedConsumers([], default) : RemoveConsumers(EntityErrors.Disabled(Path));
        }
    }

    /// <summary>
    /// Removes the messages, locks and consumers of a queue or subscription and of its subqueue, and makes every later
    /// operation fail. Called under the namespace lock, after the entity has left the registry.
    /// </summary>
    internal DeletedEntity Delete()
    {
        // The parent first: afterwards, no message can move to the subqueue.
        var consumers = Clear();

        return new DeletedEntity(this, consumers, DeadLetterQueue!.Clear());
    }

    /// <summary>
    /// Passes changes of the locks to the timers of this entity and its subqueue. Called without any broker lock.
    /// </summary>
    internal void UpdateTimers()
    {
        _locks.UpdateTimer();
        DeadLetterQueue?._locks.UpdateTimer();
    }

    /// <summary>
    /// Returns the counts and times of a queue or subscription, all of the same moment, or null when it was deleted.
    /// </summary>
    internal EntityRuntimeInfo? GetRuntimeInfo()
    {
        lock (_lock)
        {
            if (_isDeleted)
            {
                return null;
            }

            // Under both locks, so that a message on its way to the subqueue is counted once.
            long deadLetterCount;
            long deadLetterSize;
            lock (DeadLetterQueue!._lock)
            {
                deadLetterCount = DeadLetterQueue._store.Count;
                deadLetterSize = DeadLetterQueue._store.SizeInBytes;
            }

            // The counts for transfers come with https://github.com/thomhurst/Route127/issues/33.
            return new EntityRuntimeInfo(
                ActiveMessageCount: _store.Count - _store.ScheduledCount,
                deadLetterCount,
                ScheduledMessageCount: _store.ScheduledCount,
                TransferMessageCount: 0,
                TransferDeadLetterMessageCount: 0,
                _store.SizeInBytes + deadLetterSize,
                SubscriptionCount: 0,
                _times.CreatedAt,
                _times.UpdatedAt,
                _times.AccessedAt);
        }
    }

    /// <summary>
    /// Moves a message to the dead-letter subqueue, with a reason and a description as application properties. Null adds none.
    /// </summary>
    /// <remarks>
    /// Called without a lock. The caller has made sure that nobody else can receive or remove the message: it is in the state
    /// <see cref="StoredState.Locked"/>, but has no lock token. If the properties cannot be added, the message moves without
    /// them: it would otherwise stay in that state for ever. Does nothing when the entity was deleted meanwhile.
    /// </remarks>
    internal void DeadLetter(long sequenceNumber, EncodedMessage message, string? reason, string? description)
    {
        if (DeadLettering.GetChanges(null, reason, description) is { } changes)
        {
            try
            {
                message = _rewriter.Apply(message, changes);
            }
            catch (Exception)
            {
                // Also called by the timer, where an exception would end the process. Logging it is
                // https://github.com/thomhurst/Route127/issues/52.
            }
        }

        var now = GetNow();
        lock (_lock)
        {
            if (_isDeleted)
            {
                return;
            }

            Debug.Assert(_store.TryGetState(sequenceNumber, out var state) && state == StoredState.Locked, "The message is not reserved.");
            MoveToDeadLetterQueue(sequenceNumber, message, now);
        }

        DeadLetterQueue!._locks.UpdateTimer();
    }

    /// <summary>Implements <see cref="IConsumer.UpdateCredit"/>.</summary>
    internal void UpdateCredit(Consumer consumer, uint credit, bool drain)
    {
        var now = credit > 0 ? GetNow() : 0;
        lock (_lock)
        {
            if (consumer.IsClosed)
            {
                return;
            }

            SetCredit(consumer, credit);
            if (credit > 0)
            {
                // A request to receive is an access, also when there is no message for it.
                _times.MarkAccessed(EntityTimes.ToMilliseconds(now));
                Dispatch(now);
            }

            if (drain)
            {
                // A blocked sink does not delay the end of the drain: nothing more can be delivered now, and the messages stay
                // available.
                SetCredit(consumer, 0);
                consumer.Sink.OnDrained();
            }
        }

        _locks.UpdateTimer();
    }

    /// <summary>Implements <see cref="IConsumer.NotifyWritable"/>.</summary>
    internal void NotifyWritable(Consumer consumer)
    {
        var now = GetNow();
        lock (_lock)
        {
            if (consumer.IsClosed || !consumer.IsBlocked)
            {
                return;
            }

            consumer.IsBlocked = false;
            SetCredit(consumer, consumer.Credit);
            DispatchAndMarkAccessed(now);
        }

        _locks.UpdateTimer();
    }

    /// <summary>Implements <see cref="IConsumer.Close"/>.</summary>
    internal void Close(Consumer consumer)
    {
        lock (_lock)
        {
            // Messages that this consumer holds in peek-lock stay locked until they are settled or their locks end.
            consumer.IsClosed = true;
            _waiting.Remove(consumer);
            _consumers.Remove(consumer);
        }
    }

    private static BrokerError CheckSettle(in Settlement settlement, IBrokerTransaction? transaction)
    {
        if (transaction is not null)
        {
            return NotSupported("Settling in a transaction");
        }

        return settlement switch
        {
            { Kind: SettlementKind.Defer } => NotSupported("Deferring messages"),
            { Kind: SettlementKind.Release, PropertiesToModify.Count: > 0 } =>
                new BrokerError(BrokerErrorCode.InvalidArgument, "Releasing a message cannot change its properties."),
            _ => default,
        };
    }

    private static IReadOnlyList<PropertyChange>? GetChanges(in Settlement settlement) => settlement.Kind switch
    {
        SettlementKind.Abandon => DeadLettering.GetChanges(settlement.PropertiesToModify, null, null),
        SettlementKind.DeadLetter =>
            DeadLettering.GetChanges(settlement.PropertiesToModify, settlement.DeadLetterReason, settlement.DeadLetterDescription),
        _ => null,
    };

    private static BrokerError CheckSend(in SendOptions options, IBrokerTransaction? transaction)
    {
        if (transaction is not null)
        {
            return NotSupported("Sending in a transaction");
        }

        if (options.ScheduledEnqueueTime is not null)
        {
            return NotSupported("Scheduling messages");
        }

        return options.TimeToLive is not null ? NotSupported("Message time-to-live") : default;
    }

    private static BrokerError NotSupported(string operation) =>
        new(BrokerErrorCode.NotSupported, $"{operation} is not supported yet.");

    /// <summary>Refuses an operation that does not exist yet.</summary>
    private BrokerError RefuseUnsupported(string operation) => Refuse(NotSupported(operation));

    /// <summary>Returns an error, or that the entity does not exist when it was deleted.</summary>
    private BrokerError Refuse(in BrokerError error)
    {
        lock (_lock)
        {
            return _isDeleted ? EntityErrors.NotFound(Path) : error;
        }
    }

    private BrokerError CheckCanSend()
    {
        var error = CheckState(_parent is not null || _settings.CanSend);

        return error.IsSuccess && _parent is not null
            ? new BrokerError(BrokerErrorCode.NotAllowed, "Messages cannot be sent to a subqueue.")
            : error;
    }

    /// <summary>Checks that messages can be received. The status of an entity does not apply to its subqueue.</summary>
    private BrokerError CheckCanReceive() => CheckState(_parent is not null || _settings.CanReceive);

    private BrokerError CheckState(bool isEnabled) =>
        _isDeleted ? EntityErrors.NotFound(Path) : isEnabled ? default : EntityErrors.Disabled(Path);

    /// <summary>Removes everything from an entity that is being deleted.</summary>
    private ClosedConsumers Clear()
    {
        lock (_lock)
        {
            _isDeleted = true;

            // A link or a settlement can hold this object for a long time, so let go of the messages.
            _store = new MessageStore();
            _locks.Clear();

            return RemoveConsumers(EntityErrors.NotFound(Path));
        }
    }

    /// <summary>Removes every consumer. The caller notifies them after it has released all locks. Called under the lock.</summary>
    private ClosedConsumers RemoveConsumers(BrokerError reason)
    {
        Consumer[] consumers = [.. _consumers];
        _consumers.Clear();
        foreach (var consumer in consumers)
        {
            consumer.IsClosed = true;
            _waiting.Remove(consumer);
        }

        return new ClosedConsumers(consumers, reason);
    }

    /// <summary>
    /// Returns the time in UTC ticks. Never called under a lock: a clock that a test controls can run timer callbacks in this
    /// call, and those take entity locks.
    /// </summary>
    private long GetNow() => _clock.GetUtcNow().UtcTicks;

    /// <summary>Returns the message of a valid lock token, for a settlement that changes its properties.</summary>
    private BrokerError TryRead(Guid lockToken, SettlementKind kind, out EncodedMessage? message)
    {
        var now = GetNow();
        BrokerError error;
        ExhaustedMessage? exhausted;
        lock (_lock)
        {
            error = Validate(lockToken, kind, now, out var number, out exhausted);
            message = error.IsSuccess ? _store[number].Message : null;
        }

        FinishSettlement(exhausted);
        return error;
    }

    /// <summary>
    /// Finds the message of a lock token and checks that it can be settled in this way. The first step of a settlement, and
    /// <see cref="Apply"/> is the second. Called under the lock.
    /// </summary>
    private BrokerError Validate(Guid lockToken, SettlementKind kind, long now, out long number, out ExhaustedMessage? exhausted)
    {
        var error = ValidateLock(lockToken, now, out number, out exhausted);

        return error.IsSuccess && kind == SettlementKind.DeadLetter && DeadLetterQueue is null
            ? new BrokerError(BrokerErrorCode.NotAllowed, "A message in a subqueue cannot be dead-lettered.")
            : error;
    }

    /// <summary>
    /// Finds the message of a lock token. A lock whose time is over ends here if the timer has not rung yet, so the result does
    /// not depend on the timer. Called under the lock.
    /// </summary>
    private BrokerError ValidateLock(Guid lockToken, long now, out long number, out ExhaustedMessage? exhausted)
    {
        exhausted = null;
        if (_isDeleted)
        {
            number = 0;
            return EntityErrors.NotFound(Path);
        }

        if (_locks.TryGet(lockToken, out var found))
        {
            number = found.SequenceNumber;
            if (now < found.EndTicks)
            {
                return default;
            }

            _locks.Remove(lockToken);
            exhausted = CountFailedDelivery(number);
            DispatchAndMarkAccessed(now);
        }

        number = 0;
        return new BrokerError(BrokerErrorCode.MessageLockLost);
    }

    /// <summary>
    /// Settles a message whose lock is valid. Called under the lock. Returns the message when the caller has to dead-letter it
    /// with <see cref="FinishSettlement"/>.
    /// </summary>
    private ExhaustedMessage? Apply(Guid lockToken, long number, SettlementKind kind, EncodedMessage? changed, long now)
    {
        _locks.Remove(lockToken);
        switch (kind)
        {
            case SettlementKind.Complete:
                _store.Remove(number);
                return null;

            case SettlementKind.DeadLetter:
                MoveToDeadLetterQueue(number, changed ?? _store[number].Message, now);
                return null;

            case SettlementKind.Release:
                _store.SetState(number, StoredState.Ready);
                DispatchAndMarkAccessed(now);
                return null;

            case SettlementKind.Abandon:
                if (changed is not null)
                {
                    _store.Replace(number, changed);
                }

                var exhausted = CountFailedDelivery(number);
                DispatchAndMarkAccessed(now);
                return exhausted;

            default:
                throw new ArgumentOutOfRangeException(nameof(kind), kind, null);
        }
    }

    /// <summary>
    /// Makes a message without a lock available again after a failed delivery. When it failed too often, it keeps its state
    /// instead, so that nobody receives it, and the caller dead-letters it after releasing the lock. Called under the lock.
    /// </summary>
    private ExhaustedMessage? CountFailedDelivery(long number)
    {
        ref var stored = ref _store[number];
        stored.DeliveryCount++;
        var maximum = Settings.MaxDeliveryCount;
        if (DeadLetterQueue is not null && stored.DeliveryCount >= maximum)
        {
            return new ExhaustedMessage(number, stored.Message, maximum);
        }

        _store.SetState(number, StoredState.Ready);
        return null;
    }

    /// <summary>Does what a settlement leaves for after the lock.</summary>
    private void FinishSettlement(ExhaustedMessage? exhausted)
    {
        if (exhausted is { } message)
        {
            DeadLetterExhausted(message);
        }

        UpdateTimers();
    }

    private void DeadLetterExhausted(in ExhaustedMessage message) => DeadLetter(
        message.SequenceNumber, message.Message,
        DeadLettering.MaxDeliveryCountExceeded, DeadLettering.DescribeMaxDeliveryCount(message.MaxDeliveryCount));

    /// <summary>
    /// Moves a message under both locks, so that it is always in exactly one of the two entities. Called under the lock of the
    /// parent, which comes before that of its subqueue. The caller updates the timer of the subqueue.
    /// </summary>
    private void MoveToDeadLetterQueue(long number, EncodedMessage message, long now)
    {
        var target = DeadLetterQueue!;
        var moved = _store[number];
        moved.Message = message;
        if (moved.EnqueuedSequenceNumber == 0)
        {
            moved.EnqueuedSequenceNumber = number;
        }

        lock (target._lock)
        {
            target._store.Add(moved, StoredState.Ready);
            _store.Remove(number);
            target.DispatchAndMarkAccessed(now);
        }
    }

    /// <summary>Ends every lock whose time is over. The callback of the timer.</summary>
    private void ExpireLocks()
    {
        bool hasMore;
        do
        {
            var now = GetNow();
            List<ExhaustedMessage>? exhausted = null;
            lock (_lock)
            {
                var count = 0;
                while (count < ExpiryGroupSize && _locks.TryTakeEnded(now, out var number))
                {
                    count++;
                    if (CountFailedDelivery(number) is { } message)
                    {
                        (exhausted ??= []).Add(message);
                    }
                }

                hasMore = count == ExpiryGroupSize;
                DispatchAndMarkAccessed(now);
                if (!hasMore)
                {
                    _locks.RestartTimer();
                }
            }

            if (exhausted is not null)
            {
                foreach (var message in exhausted)
                {
                    DeadLetterExhausted(message);
                }
            }
        }
        while (hasMore);

        _locks.UpdateTimer();
    }

    private void SetCredit(Consumer consumer, uint credit)
    {
        consumer.Credit = credit;
        if (credit > 0 && !consumer.IsBlocked)
        {
            _waiting.Add(consumer);
        }
        else
        {
            _waiting.Remove(consumer);
        }
    }

    /// <summary>
    /// Hands ready messages to waiting consumers, one per turn, until either runs out. Without a waiting consumer or a ready
    /// message it looks at nothing. Called under the lock.
    /// </summary>
    /// <param name="now">The time in UTC ticks at which message locks start.</param>
    /// <returns>Whether a consumer received a message.</returns>
    private bool Dispatch(long now)
    {
        var isDelivered = false;
        while (_waiting.First is { } consumer && _store.TryFindReady(out var number))
        {
            if (!TryHandOver(consumer, number, now))
            {
                consumer.IsBlocked = true;
                _waiting.Remove(consumer);
                continue;
            }

            isDelivered = true;
            if (--consumer.Credit == 0)
            {
                _waiting.Remove(consumer);
            }
            else
            {
                _waiting.MoveToEnd(consumer);
            }
        }

        return isDelivered;
    }

    /// <summary>
    /// Dispatches after messages were stored. That is an access, except for a subscription: the .NET SDK documents that only
    /// receiving counts there. Called under the lock.
    /// </summary>
    /// <remarks>https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Administration/SubscriptionRuntimeProperties.cs</remarks>
    private void DispatchSent(long now)
    {
        if (Dispatch(now) || Kind != EntityKind.Subscription)
        {
            _times.MarkAccessed(EntityTimes.ToMilliseconds(now));
        }
    }

    /// <summary>Dispatches after a message or a consumer became available again. Called under the lock.</summary>
    private void DispatchAndMarkAccessed(long now)
    {
        if (Dispatch(now))
        {
            _times.MarkAccessed(EntityTimes.ToMilliseconds(now));
        }
    }

    /// <summary>
    /// Offers a message to a consumer. The only place where the receive mode matters. A refused message stays ready.
    /// </summary>
    private bool TryHandOver(Consumer consumer, long number, long now)
    {
        var delivery = _store[number].ToDelivery(number, StoredState.Ready);
        if (consumer.Mode == ReceiveMode.ReceiveAndDelete)
        {
            if (!consumer.Sink.TryDeliver(delivery))
            {
                return false;
            }

            _store.Remove(number);
            return true;
        }

        var token = Guid.NewGuid();
        var end = now + Settings.LockDuration.Ticks;
        if (!consumer.Sink.TryDeliver(delivery with { LockToken = token, LockedUntil = new DateTimeOffset(end, TimeSpan.Zero) }))
        {
            return false;
        }

        _store.SetState(number, StoredState.Locked);
        _locks.Add(token, new MessageLock(number, end));
        return true;
    }
}
