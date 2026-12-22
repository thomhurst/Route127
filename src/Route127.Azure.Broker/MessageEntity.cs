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
    // filter evaluation, message rewriting or timer creation, and no calls to other code except the clock,
    // IDeliverySink.TryDeliver and IDeliverySink.OnDrained. Those two only append to an outbox, so the order on the wire is
    // the order of the queue. See "Threads and locks" in docs/architecture.md for the order of locks.
    private readonly Lock _lock = new();

    // Nothing limits what it holds yet. The size limit of the entity and the memory budget of the broker are
    // https://github.com/thomhurst/Route127/issues/24.
    private readonly MessageStore _store = new();
    private readonly WaitingConsumers _waiting = new();
    private readonly TimeProvider _clock;

    /// <summary>Creates an empty entity.</summary>
    public MessageEntity(string path, EntityKind kind, BrokerClocks clocks)
    {
        if (kind == EntityKind.Topic)
        {
            throw new ArgumentOutOfRangeException(nameof(kind), kind, "A topic distributes messages and does not store them.");
        }

        Path = path;
        Kind = kind;
        _clock = clocks.Broker;
    }

    public string Path { get; }

    public EntityKind Kind { get; }

    public ISessionManager? Sessions => null;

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
        if (!error.IsSuccess)
        {
            return new SendResult(error, 0);
        }

        lock (_lock)
        {
            var number = _store.Add(message, GetEnqueuedTicks(), StoredState.Ready);
            Dispatch();
            return new SendResult(default, number);
        }
    }

    public BrokerError EnqueueBatch(ReadOnlySpan<EnqueueItem> items, Span<long> sequenceNumbers, IBrokerTransaction? transaction = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(sequenceNumbers.Length, items.Length);

        // Check everything first, so that a refused batch stores nothing and uses no sequence number.
        foreach (ref readonly var item in items)
        {
            ArgumentNullException.ThrowIfNull(item.Message, nameof(items));
            var error = CheckSend(item.Options, transaction);
            if (!error.IsSuccess)
            {
                return error;
            }
        }

        lock (_lock)
        {
            var enqueuedTicks = GetEnqueuedTicks();
            for (var i = 0; i < items.Length; i++)
            {
                sequenceNumbers[i] = _store.Add(items[i].Message, enqueuedTicks, StoredState.Ready);
            }

            Dispatch();
        }

        return default;
    }

    public BrokerResult<IConsumer> AddConsumer(IDeliverySink sink, in ConsumerOptions options)
    {
        ArgumentNullException.ThrowIfNull(sink);

        // A consumer without credit has nothing to receive, so the entity need not know it yet.
        return options.Session is null
            ? new BrokerResult<IConsumer>(default, new Consumer(this, sink, options.Mode))
            : new BrokerResult<IConsumer>(new BrokerError(BrokerErrorCode.NotAllowed, "The entity does not require sessions."), null);
    }

    public BrokerResult<int> Peek(long fromSequenceNumber, string? sessionId, Span<OutgoingDelivery> destination)
    {
        if (sessionId is not null)
        {
            return new BrokerResult<int>(NotSupported("Peeking at the messages of one session"), 0);
        }

        lock (_lock)
        {
            return new BrokerResult<int>(default, PeekScan.Read(_store, fromSequenceNumber, destination));
        }
    }

    public BrokerError CancelScheduled(ReadOnlySpan<long> sequenceNumbers, IBrokerTransaction? transaction = null) =>
        NotSupported("Cancelling scheduled messages");

    public SendResult EnqueueTransfer(string destinationPath, EncodedMessage message, in SendOptions options, IBrokerTransaction transaction) =>
        new(NotSupported("Sending via another entity"), 0);

    public BrokerError Settle(Guid lockToken, in Settlement settlement, IBrokerTransaction? transaction = null) =>
        NotSupported("Settling messages");

    public BrokerResult<DateTimeOffset> RenewLock(Guid lockToken) => new(NotSupported("Renewing message locks"), default);

    public BrokerResult<int> ReceiveBySequenceNumber(
        ReadOnlySpan<long> sequenceNumbers, ReceiveMode mode, string? sessionId, Span<OutgoingDelivery> destination) =>
        new(NotSupported("Receiving by sequence number"), 0);

    public BrokerResult<int> DeleteMessages(int maxCount, DateTimeOffset enqueuedBefore, string? sessionId) =>
        new(NotSupported("Deleting messages"), 0);

    /// <summary>
    /// Makes a locked message available again, at its original position. Returns false when no locked message has this number.
    /// </summary>
    internal bool TryUnlock(long sequenceNumber)
    {
        lock (_lock)
        {
            if (!_store.TryGetState(sequenceNumber, out var state) || state != StoredState.Locked)
            {
                return false;
            }

            _store.SetState(sequenceNumber, StoredState.Ready);
            Dispatch();
            return true;
        }
    }

    /// <summary>Implements <see cref="IConsumer.UpdateCredit"/>.</summary>
    internal void UpdateCredit(Consumer consumer, uint credit, bool drain)
    {
        lock (_lock)
        {
            if (consumer.IsClosed)
            {
                return;
            }

            SetCredit(consumer, credit);
            Dispatch();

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
        lock (_lock)
        {
            if (consumer.IsClosed || !consumer.IsBlocked)
            {
                return;
            }

            consumer.IsBlocked = false;
            SetCredit(consumer, consumer.Credit);
            Dispatch();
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

    private long GetEnqueuedTicks()
    {
        var ticks = _clock.GetUtcNow().UtcTicks;
        return ticks - (ticks % TimeSpan.TicksPerMillisecond);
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
    private void Dispatch()
    {
        while (_waiting.First is { } consumer && _store.TryFindReady(out var number))
        {
            if (!TryHandOver(consumer, number))
            {
                consumer.IsBlocked = true;
                _waiting.Remove(consumer);
                continue;
            }

            if (--consumer.Credit == 0)
            {
                _waiting.Remove(consumer);
            }
            else
            {
                _waiting.MoveToEnd(consumer);
            }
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
