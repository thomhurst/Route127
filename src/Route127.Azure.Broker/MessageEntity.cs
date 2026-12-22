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
    // Guards the store, the waiting consumers and the state of every consumer. While it is held: no await, I/O, logging,
    // filter evaluation, message rewriting or timer creation, and no calls to other code except
    // IDeliverySink.TryDeliver and IDeliverySink.OnDrained. Those two only append to an outbox, so the order on the wire is
    // the order of the queue. The clock is read before the lock: that holds it for less time, and the clock of a test can run
    // timer callbacks when it is read. See "Threads and locks" in docs/architecture.md for the order of locks.
    private readonly Lock _lock = new();

    // Nothing limits what it holds yet. The size limit of the entity and the memory budget of the broker are
    // https://github.com/thomhurst/Route127/issues/24.
    private MessageStore _store = new();
    private readonly WaitingConsumers _waiting = new();

    // Every consumer that is not closed, also those without credit, so that they can be closed with the entity.
    private readonly HashSet<Consumer> _consumers = [];
    private readonly TimeProvider _clock;

    // Written under the lock. Volatile, so that a description can be read without it.
    private volatile EntitySettings _settings;
    private EntityTimes _times;
    private bool _isDeleted;

    /// <summary>Creates an empty entity.</summary>
    /// <param name="id">The internal id, which gives the order of locks.</param>
    /// <param name="path">The path.</param>
    /// <param name="kind">The kind. Not a topic.</param>
    /// <param name="settings">The settings.</param>
    /// <param name="clocks">The clocks of the broker.</param>
    /// <param name="createdTicks">The time of creation, from <see cref="EntityTimes.GetTicks"/>. Passed in, because the caller holds a lock.</param>
    public MessageEntity(long id, string path, EntityKind kind, EntitySettings settings, BrokerClocks clocks, long createdTicks)
    {
        if (kind == EntityKind.Topic)
        {
            throw new ArgumentOutOfRangeException(nameof(kind), kind, "A topic distributes messages and does not store them.");
        }

        Id = id;
        Path = path;
        Kind = kind;
        _settings = settings;
        _clock = clocks.Broker;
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

    /// <summary>The description at this moment, with every value set.</summary>
    public EntityDescription Description => _settings.Description;

    /// <summary>The encoded size of all stored messages, without the overhead of storing them.</summary>
    public long SizeInBytes
    {
        get { lock (_lock) { return _store.SizeInBytes; } }
    }

    /// <summary>The number of store segments in memory, for tests.</summary>
    internal int SegmentCount
    {
        get { lock (_lock) { return _store.SegmentCount; } }
    }

    public SendResult Enqueue(EncodedMessage message, in SendOptions options, IBrokerTransaction? transaction = null)
    {
        ArgumentNullException.ThrowIfNull(message);
        var error = CheckSend(options, transaction);
        var now = EntityTimes.GetTicks(_clock);

        lock (_lock)
        {
            // The state of the entity comes first: a deleted one does not exist, whatever the message asks for.
            var stateError = CheckCanSend();
            if (!stateError.IsSuccess || !error.IsSuccess)
            {
                return new SendResult(stateError.IsSuccess ? error : stateError, 0);
            }

            var number = _store.Add(message, now, StoredState.Ready);
            DispatchSent(now);
            return new SendResult(default, number);
        }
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

        var enqueuedTicks = EntityTimes.GetTicks(_clock);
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

            DispatchSent(enqueuedTicks);
        }

        return default;
    }

    public BrokerResult<IConsumer> AddConsumer(IDeliverySink sink, in ConsumerOptions options)
    {
        ArgumentNullException.ThrowIfNull(sink);

        var consumer = new Consumer(this, sink, options.Mode);
        lock (_lock)
        {
            var error = CheckCanReceive();
            if (error.IsSuccess && _settings.RequiresSession)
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

    public BrokerError Settle(Guid lockToken, in Settlement settlement, IBrokerTransaction? transaction = null) =>
        RefuseUnsupported("Settling messages");

    public BrokerResult<DateTimeOffset> RenewLock(Guid lockToken) => new(RefuseUnsupported("Renewing message locks"), default);

    public BrokerResult<int> ReceiveBySequenceNumber(
        ReadOnlySpan<long> sequenceNumbers, ReceiveMode mode, string? sessionId, Span<OutgoingDelivery> destination) =>
        new(RefuseUnsupported("Receiving by sequence number"), 0);

    public BrokerResult<int> DeleteMessages(int maxCount, DateTimeOffset enqueuedBefore, string? sessionId) =>
        new(RefuseUnsupported("Deleting messages"), 0);

    /// <summary>
    /// Replaces the settings. Messages and consumers stay, except that the consumers are removed when the new status does not
    /// let them receive. Called under the namespace lock, so the caller reads the clock before it.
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
    /// Removes the messages and consumers, and makes every later operation fail. Called under the namespace lock, after the
    /// entity has left the registry.
    /// </summary>
    internal ClosedConsumers Delete()
    {
        lock (_lock)
        {
            _isDeleted = true;

            // A link or a settlement can hold this object for a long time, so let go of the messages.
            _store = new MessageStore();

            return RemoveConsumers(EntityErrors.NotFound(Path));
        }
    }

    /// <summary>Returns the counts and times, all of the same moment, or null when the entity was deleted.</summary>
    internal EntityRuntimeInfo? GetRuntimeInfo()
    {
        lock (_lock)
        {
            // Subqueues, which have the other counts, come with https://github.com/thomhurst/Route127/issues/12 and
            // https://github.com/thomhurst/Route127/issues/33.
            return _isDeleted
                ? null
                : new EntityRuntimeInfo(
                    ActiveMessageCount: _store.Count - _store.ScheduledCount,
                    DeadLetterMessageCount: 0,
                    ScheduledMessageCount: _store.ScheduledCount,
                    TransferMessageCount: 0,
                    TransferDeadLetterMessageCount: 0,
                    _store.SizeInBytes,
                    SubscriptionCount: 0,
                    _times.CreatedAt,
                    _times.UpdatedAt,
                    _times.AccessedAt);
        }
    }

    /// <summary>
    /// Makes a locked message available again, at its original position. Returns false when no locked message has this number.
    /// </summary>
    internal bool TryUnlock(long sequenceNumber)
    {
        var now = EntityTimes.GetTicks(_clock);
        lock (_lock)
        {
            if (!_store.TryGetState(sequenceNumber, out var state) || state != StoredState.Locked)
            {
                return false;
            }

            _store.SetState(sequenceNumber, StoredState.Ready);
            DispatchAndMarkAccessed(now);
            return true;
        }
    }

    /// <summary>Implements <see cref="IConsumer.UpdateCredit"/>.</summary>
    internal void UpdateCredit(Consumer consumer, uint credit, bool drain)
    {
        var now = credit > 0 ? EntityTimes.GetTicks(_clock) : 0;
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
                _times.MarkAccessed(now);
                Dispatch();
            }

            if (drain)
            {
                // A blocked sink does not delay the end of the drain: nothing more can be delivered now, and the messages stay
                // available.
                SetCredit(consumer, 0);
                consumer.Sink.OnDrained();
            }
        }
    }

    /// <summary>Implements <see cref="IConsumer.NotifyWritable"/>.</summary>
    internal void NotifyWritable(Consumer consumer)
    {
        var now = EntityTimes.GetTicks(_clock);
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
    }

    /// <summary>Implements <see cref="IConsumer.Close"/>.</summary>
    internal void Close(Consumer consumer)
    {
        lock (_lock)
        {
            // Messages that this consumer holds in peek-lock stay locked. The end of a lock, which frees them, is
            // https://github.com/thomhurst/Route127/issues/12.
            consumer.IsClosed = true;
            _waiting.Remove(consumer);
            _consumers.Remove(consumer);
        }
    }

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
    private BrokerError RefuseUnsupported(string operation)
    {
        lock (_lock)
        {
            return _isDeleted ? EntityErrors.NotFound(Path) : NotSupported(operation);
        }
    }

    private BrokerError CheckCanSend() => CheckState(_settings.CanSend);

    private BrokerError CheckCanReceive() => CheckState(_settings.CanReceive);

    private BrokerError CheckState(bool isEnabled) =>
        _isDeleted ? EntityErrors.NotFound(Path) : isEnabled ? default : EntityErrors.Disabled(Path);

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
    /// <returns>Whether a consumer received a message.</returns>
    private bool Dispatch()
    {
        var isDelivered = false;
        while (_waiting.First is { } consumer && _store.TryFindReady(out var number))
        {
            if (!TryHandOver(consumer, number))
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
    private void DispatchSent(long nowTicks)
    {
        if (Dispatch() || Kind != EntityKind.Subscription)
        {
            _times.MarkAccessed(nowTicks);
        }
    }

    /// <summary>Dispatches after a message or a consumer became available again. Called under the lock.</summary>
    private void DispatchAndMarkAccessed(long nowTicks)
    {
        if (Dispatch())
        {
            _times.MarkAccessed(nowTicks);
        }
    }

    /// <summary>
    /// Offers a message to a consumer. The only place where the receive mode matters. A refused message stays ready.
    /// </summary>
    private bool TryHandOver(Consumer consumer, long number)
    {
        // Peek-lock: the lock token and the end of the lock belong in this delivery, and the lock starts below.
        var delivery = _store[number].ToDelivery(number, StoredState.Ready);
        if (!consumer.Sink.TryDeliver(delivery))
        {
            return false;
        }

        if (consumer.Mode == ReceiveMode.ReceiveAndDelete)
        {
            _store.Remove(number);
        }
        else
        {
            _store.SetState(number, StoredState.Locked);
        }

        return true;
    }
}
