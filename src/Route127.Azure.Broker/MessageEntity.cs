using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Route127.Memory;

namespace Route127.Azure.Broker;

/// <summary>
/// An entity that stores messages: a queue, a subscription or a subqueue. Coordinates the store and the consumers under one
/// lock.
/// </summary>
/// <remarks>
/// Between two calls, either no message is ready or no consumer is waiting. Whatever changes one of them therefore ends with
/// <see cref="Dispatch"/>. When the entity requires sessions, this holds for each session with its consumer.
/// </remarks>
internal sealed partial class MessageEntity : IMessageEntity, IIdleEntity
{
    // How many locks that ended are handled before other threads get a turn.
    private const int ExpiryGroupSize = 64;

    private const string TransferDeadLetterSuffix = "/$Transfer/$DeadLetterQueue";

    // A larger batch gets an array for its duplicates.
    private const int StackedFlags = 256;

    // How many scheduled messages become active before other threads get a turn.
    private const int ActivationGroupSize = 256;

    // Guards the store, the message locks, the waiting consumers and the state of every consumer. While it is held: no
    // await, I/O, logging, filter evaluation or message rewriting, no calls to a clock or timer, and no calls to other code
    // except IDeliverySink.TryDeliver and IDeliverySink.OnDrained. Those two only append to an outbox, so the order on the
    // wire is the order of the queue. See "Threads and locks" in docs/architecture.md for the order of locks.
    private readonly Lock _lock = new();

    // Shared with the subqueue and, for a subscription, with its topic.
    private readonly EntitySize _size;
    private MessageStore _store;
    private readonly WaitingConsumers _waiting = new();

    // Every consumer that is not closed, also those without credit, so that they can be closed with the entity.
    private readonly HashSet<Consumer> _consumers = [];

    // The locks of the messages, or those of the sessions when the entity requires them.
    private readonly LockTracker _locks;

    // Null until the first message is scheduled, because most entities never have one. Set once, under the lock. The calls of
    // UpdateTimer read it after the lock: a thread that changed the schedule saw the tracker under the lock, and any other
    // thread has nothing to pass on.
    private ScheduleTracker? _schedule;

    // Null until the first message with a deadline, under the same rules as the schedule. Always null in a subqueue, whose messages
    // never expire.
    private MessageExpiry? _expiry;

    // Null when the entity does not require sessions. Whether it does never changes.
    private readonly SessionManager? _sessions;

    private readonly BrokerClocks _clocks;
    private readonly TimeProvider _clock;
    private readonly ILogger _logger;
    private readonly ReasonLog _reasonLog;
    private readonly IMessageRewriter _rewriter;
    private readonly Forwarding _forwarding;

    // Null until the settings name a destination for the messages of this entity, and kept when they no longer do.
    private EntityForwarder? _forwarder;

    // The messages whose header is too large, in the state Locked, on their way to the dead-letter subqueue. They stay here until they
    // have moved, so that the timer of the locks finds them when there was no memory for that. Null until the first one.
    private Queue<long>? _largeHeaders;

    // Null until a transaction sends a message via this entity.
    private TransferList? _transfers;

    // Created when a message or a client first needs it. Set once, under the lock.
    private volatile MessageEntity? _transferDeadLetterQueue;

    // Null in a subqueue, where nothing expires.
    private readonly IExpiryObserver? _expiryObserver;

    // For a subqueue: the entity that it belongs to and whose settings it uses.
    private readonly MessageEntity? _parent;

    // Written under the lock. Volatile, so that a description can be read without it.
    private volatile EntitySettings _settings;
    private EntityTimes _times;

    // When a client last used this entity, in UTC ticks. More counts here than for the time of the last access in _times.
    private long _lastActivity;
    private bool _isDeleted;

    /// <summary>Creates an empty queue or subscription, with its dead-letter subqueue.</summary>
    /// <param name="id">The internal id, which gives the order of locks. The two subqueues get the next ones.</param>
    /// <param name="path">The path.</param>
    /// <param name="kind">Queue or subscription.</param>
    /// <param name="settings">The settings.</param>
    /// <param name="clocks">The clocks of the broker.</param>
    /// <param name="rewriter">Changes the properties of messages.</param>
    /// <param name="forwarding">Delivers messages to other entities.</param>
    /// <param name="createdTicks">The time of creation, from <see cref="EntityTimes.GetTicks"/>. Passed in, because the caller holds a lock.</param>
    /// <param name="size">Counts what the entity holds. A subscription shares that of its topic.</param>
    /// <param name="topic">For a subscription: its topic.</param>
    /// <param name="expiryObserver">Learns how many messages expire, or null.</param>
    /// <param name="logger">Gets the events of the entity. Must not throw.</param>
    public MessageEntity(
        long id, string path, EntityKind kind, EntitySettings settings, BrokerClocks clocks, IMessageRewriter rewriter, Forwarding forwarding,
        long createdTicks, EntitySize size, TopicEntity? topic = null, IExpiryObserver? expiryObserver = null, ILogger? logger = null)
        : this(id, path, kind, settings, clocks, rewriter, forwarding, createdTicks, size, parent: null, logger ?? NullLogger.Instance)
    {
        Topic = topic;
        _expiryObserver = expiryObserver;
        if (settings.RequiresSession)
        {
            _sessions = new SessionManager(this, _locks, clocks.Connection, size, _logger);
        }

        if (settings.DuplicateDetectionWindow is { } window)
        {
            Duplicates = new DuplicateDetector(window, _clock, _lock, size.Memory, forwarding.TimerRetries);
        }

        if (kind is not (EntityKind.Queue or EntityKind.Subscription))
        {
            throw new ArgumentOutOfRangeException(
                nameof(kind), kind, "A topic does not store messages, and a subqueue is created with its parent.");
        }

        DeadLetterQueue = new MessageEntity(
            id + 1, path + "/$DeadLetterQueue", EntityKind.DeadLetterQueue, settings, clocks, rewriter, forwarding, createdTicks, size,
            parent: this, _logger);
        StartForwarding();
        DeadLetterQueue.StartForwarding();
    }

    private MessageEntity(
        long id, string path, EntityKind kind, EntitySettings settings, BrokerClocks clocks, IMessageRewriter rewriter, Forwarding forwarding,
        long createdTicks, EntitySize size, MessageEntity? parent, ILogger logger)
    {
        _size = size;
        _store = new MessageStore(size);
        Id = id;
        Path = path;
        Kind = kind;
        _clocks = clocks;
        _clock = clocks.Broker;
        _logger = logger;
        _reasonLog = new ReasonLog(path, clocks.Connection, logger);
        _settings = settings;
        _rewriter = rewriter;
        _forwarding = forwarding;
        _parent = parent;
        _locks = new LockTracker(_clock, ExpireLocks, forwarding.TimerRetries);
        _times = new EntityTimes(createdTicks);
        _lastActivity = createdTicks;
        if (kind == EntityKind.Subscription)
        {
            _times.StartAccessedAtCreation();
        }
    }

    /// <summary>The internal id. Entity locks are taken in ascending order of it.</summary>
    public long Id { get; }

    public string Path { get; }

    public EntityKind Kind { get; }

    public ISessionManager? Sessions => _sessions;

    /// <summary>For a subscription, and for the subqueue of a topic: the topic, which has the size limit of messages.</summary>
    public TopicEntity? Topic { get; private init; }

    public TimeSpan? IdleTimeout => _settings.IdleTimeout;

    public long PlannedTicks { get; set; }

    /// <summary>The dead-letter subqueue. Null for a subqueue, because its messages stay until a client removes them.</summary>
    public MessageEntity? DeadLetterQueue { get; }

    /// <summary>The description at this moment, with every value set. For a subqueue: that of its parent.</summary>
    public EntityDescription Description => Settings.Description;

    /// <summary>The encoded size of all stored messages, without the overhead of storing them.</summary>
    public long SizeInBytes
    {
        get { lock (_lock) { return _store.SizeInBytes; } }
    }

    /// <summary>The name of the queue or topic that gets the messages of this entity, or null.</summary>
    private string? ForwardingTarget => Kind switch
    {
        EntityKind.DeadLetterQueue => _parent!._settings.ForwardDeadLetteredMessagesTo,
        EntityKind.TransferDeadLetterQueue => null,
        _ => _settings.ForwardTo,
    };

    /// <summary>
    /// Where ready messages go now, or null when they stay. A status that stops receivers stops them too. For a subqueue, the parent
    /// can change this at any time, because it does not hold the lock of the subqueue. So read it once for each decision.
    /// </summary>
    private string? CurrentDestination => _parent is not null || _settings.CanReceive ? ForwardingTarget : null;

    // A new lock duration applies to locks that are taken or renewed later, and a new maximum delivery count to the next failed
    // delivery. A subqueue has no settings of its own.
    private EntitySettings Settings => (_parent ?? this)._settings;

    /// <summary>
    /// The lock of the entity, for its <see cref="SessionManager"/> and for <see cref="IdleDeletion"/>, under the same rules.
    /// </summary>
    internal Lock SyncRoot => _lock;

    /// <summary>How long a new or renewed lock lasts.</summary>
    internal TimeSpan LockDuration => Settings.LockDuration;

    /// <summary>The size limit of one message, which is also that of the state of a session.</summary>
    internal long MaxMessageSizeInBytes => Topic?.MaxMessageSizeInBytes ?? Settings.MaxMessageSizeInBytes;

    /// <summary>The size limit of the whole entity, or of the topic of a subscription.</summary>
    internal long MaxSizeInBytes => Topic?.MaxSizeInBytes ?? Settings.MaxSizeInBytes;

    /// <summary>Whether a subscription gets the messages of its topic. A disabled one does. Takes no lock.</summary>
    internal bool IsCollecting => _settings.CanSend;

    /// <summary>Null when the entity does not look for duplicates. Whether it does never changes.</summary>
    internal DuplicateDetector? Duplicates { get; }

    /// <summary>The number of store segments in memory, for tests.</summary>
    internal int SegmentCount
    {
        get { lock (_lock) { return _store.SegmentCount; } }
    }

    /// <summary>The number of consumers that are not closed, for tests.</summary>
    internal int ConsumerCount
    {
        get { lock (_lock) { return _consumers.Count; } }
    }

    /// <summary>The number of locked messages and of entries for the ends of their locks, for tests.</summary>
    internal (int Locks, int Entries) LockCounts
    {
        get { lock (_lock) { return (_locks.Count, _locks.EntryCount); } }
    }

    /// <summary>
    /// Whether messages expire at their time. Azure documents that expiry is not enforced while no client listens, but not what
    /// listening means. Here it is a receiver of this entity, with or without credit. A peek or a receiver of the subqueue does not
    /// count. That is unconfirmed: see docs/compatibility.md. Called under the lock.
    /// </summary>
    /// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-expiration</remarks>
    internal bool IsListenedTo => _consumers.Count > 0;

    /// <summary>Whether the entity ever had a message that expires. Can be read without the lock.</summary>
    internal bool CanExpire => _expiry is not null;

    /// <summary>The longest time-to-live of a message, which also applies to a message without one.</summary>
    private TimeSpan MaxTimeToLive
    {
        get
        {
            var own = _settings.DefaultMessageTimeToLive;

            return Topic?.DefaultMessageTimeToLive is { } shared && shared < own ? shared : own;
        }
    }

    /// <summary>The number of entries for messages that expire, and of those that fit without new memory, for tests.</summary>
    internal (int Entries, int Capacity) ExpiryCounts
    {
        get { lock (_lock) { return _expiry?.Counts ?? default; } }
    }

    /// <summary>The number of deadlines that need no entry, for tests.</summary>
    internal long OrderedDeadlineCount
    {
        get { lock (_lock) { return _expiry?.OrderedCount ?? 0; } }
    }

    /// <summary>The number of entries for scheduled messages, and of those that fit without new memory, for tests.</summary>
    internal (int Entries, int Capacity) ScheduleCounts
    {
        get { lock (_lock) { return (_schedule?.EntryCount ?? 0, _schedule?.Capacity ?? 0); } }
    }

    public BrokerResult<long> GetSendLimit()
    {
        lock (_lock)
        {
            // Only the topic of a subscription adds messages to it, through AddCopies.
            var error = Kind == EntityKind.Subscription && !_isDeleted
                ? new BrokerError(BrokerErrorCode.NotAllowed, "Messages cannot be sent to a subscription.")
                : CheckCanSend();

            return new BrokerResult<long>(error, error.IsSuccess ? _settings.MaxMessageSizeInBytes : 0);
        }
    }

    public SendResult Enqueue(EncodedMessage message, in SendOptions options, IBrokerTransaction? transaction = null)
    {
        ArgumentNullException.ThrowIfNull(message);

        return transaction is null
            ? Enqueue(message, options, GetReceived(message))
            : EnqueueInTransaction(message, options, transaction);
    }

    /// <inheritdoc cref="ForwardedValues.ForReceived"/>
    internal static ForwardedValues GetReceived(EncodedMessage message) => message.ReceivedBytes is > 0 and var held
        ? new ForwardedValues(0, 0, null, ForwardingCredit.ForReceived(held))
        : default;

    /// <summary>Stores a message that another entity forwards, under the same conditions as one from a client.</summary>
    internal BrokerError EnqueueForwarded(EncodedMessage message, in SendOptions options, in ForwardedValues forwarded)
    {
        var error = Enqueue(message, options, forwarded).Error;

        // The text becomes the dead-letter description. For clients, the protocol writes one with the sizes.
        return error is { Code: BrokerErrorCode.QuotaExceeded, Detail: null }
            ? new BrokerError(error.Code, $"The queue '{Path}' has reached its maximum size.")
            : error;
    }

    private SendResult Enqueue(EncodedMessage message, in SendOptions options, in ForwardedValues forwarded)
    {
        if (Duplicates is not null)
        {
            long sequenceNumber = 0;
            var result = EnqueueBatch([new EnqueueItem(message, options)], new Span<long>(ref sequenceNumber), forwarded);

            return new SendResult(result, sequenceNumber);
        }

        var now = GetNow();
        var error = CheckSend(options);
        var isDeadLetteredAtOnce = IsDeadLetteredAtOnce(message, options, now);
        var length = message.Bytes.Length;
        long overhead = GetOverhead(options, isDeadLetteredAtOnce);
        if (message.Chunks is { } chunks)
        {
            length += chunks.Length;
            overhead += message.GetChunkOverhead(withChunks: !forwarded.AreChunksHeld);
        }

        var isReserved = TryReserve(length, overhead, forwarded.Credit, ref error);
        long number = 0;
        try
        {
            lock (_lock)
            {
                // The state of the entity comes first: a deleted one does not exist, whatever the message asks for.
                var stateError = CheckCanSend();
                error = stateError.IsSuccess ? error : stateError;
                if (error.IsSuccess)
                {
                    number = AddSent(message, options, forwarded, isDeadLetteredAtOnce, now);
                    MakeSessionsReady(number, now);
                    DispatchSent(now);
                }
            }
        }
        catch (OutOfMemoryException) when (isReserved)
        {
            _size.Release(length, overhead);
            throw;
        }

        if (!error.IsSuccess)
        {
            if (isReserved)
            {
                _size.Release(length, overhead);
            }

            RecordRefusal(error.Code);

            return new SendResult(error, 0);
        }

        UpdateTimers();
        if (isDeadLetteredAtOnce)
        {
            DeadLetterLargeHeaders();
        }

        return new SendResult(default, number);
    }

    public BrokerError EnqueueBatch(ReadOnlySpan<EnqueueItem> items, Span<long> sequenceNumbers, IBrokerTransaction? transaction = null) =>
        transaction is null
            ? EnqueueBatch(items, sequenceNumbers, ForwardedValues.ForReceived(items))
            : EnqueueBatchInTransaction(items, sequenceNumbers, transaction);

    private BrokerError EnqueueBatch(ReadOnlySpan<EnqueueItem> items, Span<long> sequenceNumbers, in ForwardedValues forwarded)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(sequenceNumbers.Length, items.Length);

        // Check everything first, so that a refused batch stores nothing and uses no sequence number.
        var now = GetNow();
        var error = default(BrokerError);
        var hasLargeHeader = false;
        foreach (ref readonly var item in items)
        {
            ArgumentNullException.ThrowIfNull(item.Message, nameof(items));
            hasLargeHeader |= IsDeadLetteredAtOnce(item.Message, item.Options, now);
            if (error.IsSuccess)
            {
                error = CheckSend(item.Options);
            }
        }

        // Empty when the entity does not look for duplicates.
        var isDuplicate = Duplicates is null ? [] : items.Length <= StackedFlags ? stackalloc bool[items.Length] : new bool[items.Length];
        Duplicates?.FindRepetitions(items, isDuplicate);
        if (error.IsSuccess)
        {
            if (items.Length > 1)
            {
                // Room for a known duplicate could be missing for the ids of the other messages. One message has no others, so it is
                // only looked up when it finds no room.
                FindDuplicates(items, isDuplicate, now);
            }

            error = StoreUnique(items, isDuplicate, sequenceNumbers, forwarded, now);
        }
        else
        {
            // A deleted entity does not exist, whatever the messages ask for.
            lock (_lock)
            {
                var stateError = CheckCanSend();
                error = stateError.IsSuccess ? error : stateError;
            }
        }

        if (!error.IsSuccess)
        {
            RecordRefusal(error.Code);

            return error;
        }

        UpdateTimers();
        if (hasLargeHeader)
        {
            DeadLetterLargeHeaders();
        }

        return default;
    }

    /// <summary>
    /// Stores the messages of a batch that are not duplicates. When they or their ids do not fit, it looks for messages that became
    /// duplicates meanwhile, and tries again without them. Each try has fewer messages, so it ends.
    /// </summary>
    private BrokerError StoreUnique(
        ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, Span<long> sequenceNumbers, in ForwardedValues forwarded, long now)
    {
        while (true)
        {
            var duplicates = isDuplicate.Count(true);
            var error = Store(items, isDuplicate, sequenceNumbers, forwarded, now);
            if (error.Code is not (BrokerErrorCode.QuotaExceeded or BrokerErrorCode.ServerBusy or BrokerErrorCode.MessageSizeExceeded))
            {
                return error;
            }

            if (RemoveExpired())
            {
                // There was no room for the ids. The messages themselves have tried this already.
                continue;
            }

            if (Duplicates is null)
            {
                return error;
            }

            // A refused store can have found some of the duplicates already, so all of them are counted.
            FindDuplicates(items, isDuplicate, now);
            if (isDuplicate.Count(true) == duplicates)
            {
                return error;
            }
        }
    }

    /// <summary>
    /// Reserves room for the messages that are not duplicates and stores them, or changes nothing when it returns an error or when there
    /// is no memory.
    /// </summary>
    private BrokerError Store(
        ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, Span<long> sequenceNumbers, in ForwardedValues forwarded, long now)
    {
        var error = default(BrokerError);
        var (bytes, overhead) = GetCharge(items, isDuplicate, forwarded.AreChunksHeld, now);

        // Usually there is room for everything, and one step reserves it. Otherwise each id looks for its own room under the lock,
        // where it can take that of expired ids.
        var idCharge = Duplicates is null ? 0 : DuplicateDetector.GetCharge(items, isDuplicate);
        var isIdReserved = idCharge > 0 && _size.TryReserve(bytes, overhead + idCharge, MaxSizeInBytes, forwarded.Credit).IsSuccess;
        var isReserved = isIdReserved || TryReserve(bytes, overhead, forwarded.Credit, ref error);
        var found = 0;
        try
        {
            lock (_lock)
            {
                var stateError = CheckCanSend();
                error = stateError.IsSuccess ? error : stateError;
                var idPosition = Duplicates?.NextPosition ?? 0;
                if (error.IsSuccess && Duplicates is not null)
                {
                    error = Duplicates.Add(items, isDuplicate, now, forwarded.Credit?.Use(bytes + overhead), isIdReserved, out found);
                }

                if (error.IsSuccess)
                {
                    AddAllSent(items, isDuplicate, sequenceNumbers, forwarded, idPosition, isIdReserved, now);
                    DispatchSent(now);
                }
            }
        }
        catch (OutOfMemoryException) when (isReserved)
        {
            _size.Release(bytes, overhead + (isIdReserved ? idCharge : 0));
            throw;
        }

        // Give back what was not stored.
        if (isReserved && (!error.IsSuccess || found > 0))
        {
            var (storedBytes, storedOverhead) = error.IsSuccess ? GetCharge(items, isDuplicate, forwarded.AreChunksHeld, now) : default;
            if (isIdReserved)
            {
                overhead += idCharge;
                storedOverhead += error.IsSuccess ? DuplicateDetector.GetCharge(items, isDuplicate) : 0;
            }

            _size.Release(bytes - storedBytes, overhead - storedOverhead);
        }

        return error;
    }

    /// <summary>
    /// Stores the messages of a batch that are not duplicates. Without memory for all of them, it stores none and forgets their ids. What
    /// is reserved then still belongs to the caller. Called under the lock.
    /// </summary>
    private void AddAllSent(
        ReadOnlySpan<EnqueueItem> items, ReadOnlySpan<bool> isDuplicate, Span<long> sequenceNumbers, in ForwardedValues forwarded,
        long idPosition, bool isIdReserved, long now)
    {
        var first = _store.NextNumber;
        var count = 0;
        try
        {
            for (; count < items.Length; count++)
            {
                ref readonly var item = ref items[count];
                sequenceNumbers[count] = !isDuplicate.IsEmpty && isDuplicate[count]
                    ? _store.SkipNumber()
                    : AddSent(item.Message, item.Options, forwarded, IsDeadLetteredAtOnce(item.Message, item.Options, now), now);
            }
        }
        catch (OutOfMemoryException)
        {
            // Removing the messages gives back what they had, so count it once more before.
            var (bytes, overhead) = GetCharge(
                items[..count], isDuplicate.IsEmpty ? isDuplicate : isDuplicate[..count], forwarded.AreChunksHeld, now);
            _size.Add(bytes, overhead);
            RemoveAddedFrom(first);
            Duplicates?.Undo(idPosition, isIdReserved);
            throw;
        }

        MakeSessionsReady(first, now);
    }

    public BrokerResult<IConsumer> AddConsumer(IDeliverySink sink, in ConsumerOptions options)
    {
        ArgumentNullException.ThrowIfNull(sink);

        var consumer = new Consumer(this, sink, options.Mode);
        var now = _sessions is null ? 0 : GetNow();
        var followUp = default(FollowUp);
        BrokerError error;
        lock (_lock)
        {
            error = CheckCanAddReceiver();
            if (error.IsSuccess)
            {
                error = _sessions is not null
                    ? _sessions.Connect(consumer, options.Session, now, ref followUp)
                    : CheckNoSession(isNamed: options.Session is not null);
            }

            if (error.IsSuccess)
            {
                _consumers.Add(consumer);
            }
        }

        if (error.IsSuccess)
        {
            // The consumer has no credit yet, so it cannot miss anything. This also starts the timer.
            _expiry?.ExpireDue();
        }

        Finish(followUp);
        return new BrokerResult<IConsumer>(error, error.IsSuccess ? consumer : null);
    }

    public BrokerResult<int> Peek(long fromSequenceNumber, string? sessionId, Span<OutgoingDelivery> destination)
    {
        var now = GetActivityTime();
        lock (_lock)
        {
            var error = CheckCanReceive();
            if (error.IsSuccess && _sessions is null)
            {
                error = CheckNoSession(isNamed: sessionId is not null);
            }

            if (!error.IsSuccess)
            {
                return new BrokerResult<int>(error, 0);
            }

            RecordActivity(now);

            return new BrokerResult<int>(default, sessionId is null
                ? PeekScan.Read(_store, fromSequenceNumber, destination)
                : _sessions!.Peek(_store, sessionId, fromSequenceNumber, destination));
        }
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

        UpdateTimers();
        return error;
    }

    public BrokerError Settle(Guid lockToken, in Settlement settlement, IBrokerTransaction? transaction = null)
    {
        if (transaction is not null)
        {
            return SettleInTransaction(lockToken, settlement, transaction);
        }

        var error = CheckSettle(settlement);
        if (!error.IsSuccess)
        {
            return Refuse(error);
        }

        EncodedMessage? changed = null;
        if (GetChanges(settlement) is { } changes)
        {
            error = TryRead(lockToken, settlement, out var original);
            if (!error.IsSuccess)
            {
                return error;
            }

            var rewritten = _rewriter.Apply(original!, changes);
            if (!rewritten.IsSuccess)
            {
                // The message keeps its lock, so the client can settle it in another way.
                return rewritten.Error;
            }

            changed = rewritten.Value;
        }

        var now = GetNow();
        var followUp = default(FollowUp);
        long number;
        lock (_lock)
        {
            error = Validate(lockToken, settlement, now, ref followUp, out number);
            if (error.IsSuccess)
            {
                Apply(lockToken, number, settlement.Kind, changed, now, ref followUp);
            }
        }

        Finish(followUp);
        if (error.IsSuccess && settlement.Kind == SettlementKind.DeadLetter)
        {
            LogDeadLetteredByReceiver(number);
        }

        return error;
    }

    public BrokerResult<DateTimeOffset> RenewLock(Guid lockToken)
    {
        var now = GetNow();
        var end = now + Settings.LockDuration.Ticks;
        BrokerError error;
        var followUp = default(FollowUp);
        lock (_lock)
        {
            // A settlement in a transaction keeps the lock, so it can still be renewed.
            error = _locks.IsSuspended(lockToken) ? default : ValidateLock(lockToken, sessionId: null, now, ref followUp, out _);
            if (error.IsSuccess && _sessions is not null)
            {
                error = new BrokerError(
                    BrokerErrorCode.NotAllowed, "A message of a session has no lock of its own. Renew the lock of the session instead.");
            }

            if (error.IsSuccess)
            {
                _locks.Renew(lockToken, end);
            }
        }

        Finish(followUp);
        return new BrokerResult<DateTimeOffset>(error, error.IsSuccess ? new DateTimeOffset(end, TimeSpan.Zero) : default);
    }

    public BrokerResult<int> ReceiveBySequenceNumber(
        ReadOnlySpan<long> sequenceNumbers, ReceiveMode mode, string? sessionId, Span<OutgoingDelivery> destination)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(destination.Length, sequenceNumbers.Length);

        ExpireBeforeReceive();
        var error = default(BrokerError);
        bool hasMore;
        do
        {
            // Read again for every group: finishing one takes time, in which the lock of the session can end.
            var now = GetNow();
            var followUp = default(FollowUp);
            try
            {
                lock (_lock)
                {
                    // A lock that is over returns its message first, so the result does not depend on the timer.
                    hasMore = EndLocks(now, ref followUp);
                    if (!hasMore)
                    {
                        error = ReceiveDeferred(sequenceNumbers, mode, sessionId, destination, now, ref followUp);
                        RecordReceive(error, now);
                    }
                }
            }
            finally
            {
                // Also when there was no memory for all of it: locks can have ended before.
                Finish(followUp);
            }
        }
        while (hasMore);

        if (error.IsSuccess)
        {
            _size.Memory.RecordTraffic();
        }

        return new BrokerResult<int>(error, error.IsSuccess ? sequenceNumbers.Length : 0);
    }

    public BrokerResult<int> DeleteMessages(int maxCount, DateTimeOffset enqueuedBefore, string? sessionId)
    {
        // A message that is due must reach the dead-letter subqueue if the entity asks for that.
        ExpireBeforeReceive();
        var before = EntityTimes.ToMilliseconds(enqueuedBefore.UtcTicks);
        var error = default(BrokerError);
        var count = 0;
        bool hasMore;
        do
        {
            var now = GetNow();
            var followUp = default(FollowUp);
            try
            {
                lock (_lock)
                {
                    // A lock that is over returns its message first, so the result does not depend on the timer.
                    hasMore = EndLocks(now, ref followUp);
                    if (!hasMore)
                    {
                        error = StartReceive(now);
                        if (error.IsSuccess && _sessions is null)
                        {
                            error = CheckNoSession(isNamed: sessionId is not null);
                        }

                        if (error.IsSuccess)
                        {
                            count = sessionId is null
                                ? BatchDeletion.Remove(this, _store, maxCount, before)
                                : BatchDeletion.Remove(this, _store, _sessions!.FindFirstReady(sessionId), maxCount, before);
                        }

                        RecordReceive(error, now);
                    }
                }
            }
            finally
            {
                // Also when there was no memory for all of it: locks can have ended before.
                Finish(followUp);
            }
        }
        while (hasMore);

        if (count > 0)
        {
            _size.Memory.RecordTraffic();
        }

        return new BrokerResult<int>(error, count);
    }

    /// <summary>
    /// Replaces the settings of a queue or subscription. Messages, their locks and consumers stay, except that the consumers are
    /// removed when the new status does not let them receive or when the messages now go to another entity. The status does not
    /// apply to the subqueues. Called under the namespace lock, so the caller reads the clock before it.
    /// </summary>
    internal UpdatedEntity Update(EntitySettings settings, long nowTicks)
    {
        ClosedConsumers closed;
        lock (_lock)
        {
            _settings = settings;
            _times.MarkUpdated(nowTicks);
            RecordActivity(nowTicks);
            if (settings.DuplicateDetectionWindow is { } window)
            {
                Duplicates?.SetWindow(window, nowTicks);
            }

            closed = OnSettingsChanged();
        }

        // On its own: a consumer that is added in between sees the new settings.
        lock (DeadLetterQueue!._lock)
        {
            return new UpdatedEntity(this, closed, DeadLetterQueue.OnSettingsChanged());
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
        var deadLetterConsumers = DeadLetterQueue!.Clear();

        return new DeletedEntity(
            this, consumers, deadLetterConsumers, _transferDeadLetterQueue?.Clear() ?? ClosedConsumers.None);
    }

    /// <summary>
    /// Returns when a client last used the entity or one of its subqueues. A forwarding entity counts as one with a receiver, and a
    /// receiver keeps an entity in use for as long as it can receive a message.
    /// </summary>
    /// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-expiration#idleness</remarks>
    public long GetLastActivity(long now) => _settings.ForwardTo is not null
        ? now
        : Math.Max(
            Math.Max(GetOwnActivity(now), DeadLetterQueue!.GetOwnActivity(now)), _transferDeadLetterQueue?.GetOwnActivity(now) ?? 0);

    /// <summary>Returns when a client last used this entity, without its subqueues.</summary>
    internal long GetOwnActivity(long now)
    {
        lock (_lock)
        {
            // A message that waits to be sent on would be lost with the entity.
            if (_sessions is { HasWaiters: true } || _transfers is { Waiting.Count: > 0 })
            {
                return now;
            }

            foreach (var consumer in _consumers)
            {
                if (consumer.Credit > 0)
                {
                    return now;
                }
            }

            return _lastActivity;
        }
    }

    /// <summary>Records that a client changed something that belongs to the entity, such as a rule. Called without its lock.</summary>
    internal void MarkUsed(long now)
    {
        lock (_lock)
        {
            RecordActivity(now);
        }
    }

    /// <summary>Logs why a dead-letter reason could not be added to a message of this entity.</summary>
    internal ReasonLog ReasonLog => _reasonLog;

    /// <summary>The subqueue for messages that could not be forwarded, or null when nothing has needed it yet.</summary>
    internal MessageEntity? CreatedTransferDeadLetterQueue => _transferDeadLetterQueue;

    /// <summary>
    /// Returns the subqueue for messages that could not be forwarded, and creates it when it is first needed. For a subqueue: that
    /// of its parent. Null when the entity was deleted. Called without a lock.
    /// </summary>
    internal MessageEntity? GetTransferDeadLetterQueue()
    {
        if (_parent is not null)
        {
            return _parent.GetTransferDeadLetterQueue();
        }

        if (_transferDeadLetterQueue is { } existing)
        {
            return existing;
        }

        lock (_lock)
        {
            return _isDeleted
                ? null
                : _transferDeadLetterQueue ??= new MessageEntity(
                    Id + 2, Path + TransferDeadLetterSuffix, EntityKind.TransferDeadLetterQueue, _settings, _clocks, _rewriter, _forwarding,
                    _times.CreatedAt.UtcTicks, _size, parent: this, _logger);
        }
    }

    /// <summary>
    /// Records that a client uses the entity, which postpones its deletion by <see cref="IdleDeletion"/>. Called under the lock.
    /// </summary>
    internal void RecordActivity(long now) => _lastActivity = Math.Max(_lastActivity, now);

    /// <summary>
    /// Creates the subqueue of a topic for messages that could not be sent via it. A topic has no settings for receivers, so the
    /// defaults of a queue apply.
    /// </summary>
    internal static MessageEntity CreateTransferDeadLetterQueue(
        TopicEntity topic, BrokerClocks clocks, IMessageRewriter rewriter, Forwarding forwarding, long createdTicks, ILogger logger) =>
        new(
            topic.Id + 1, topic.Path + TransferDeadLetterSuffix, EntityKind.TransferDeadLetterQueue,
            new EntitySettings(EntityDefaults.Fill(new QueueDescription(topic.Path), EntityValidation.MaxMessageSizeInKilobytes)),
            clocks, rewriter, forwarding, createdTicks, topic.Size, parent: null, logger)
        {
            Topic = topic,
        };

    /// <summary>The messages that go to another entity via this queue. Created when it is first read. Called under the lock.</summary>
    internal TransferList Transfers =>
        _transfers ??= new TransferList(_size, _forwarding, _lock, Path, _reasonLog, GetTransferDeadLetterQueue);

    /// <summary>
    /// Adds a message that goes to another entity via this queue. The caller has checked that the destination exists. Can also
    /// be called while the lock of the entity is held, so that it is part of a larger change.
    /// </summary>
    internal BrokerError AddTransfer(string destination, EncodedMessage message, in SendOptions options)
    {
        lock (_lock)
        {
            var error = CheckCanSend();
            if (error.IsSuccess)
            {
                Transfers.Add(destination, message, options);
                _size.Memory.RecordTraffic();
            }

            return error;
        }
    }

    /// <summary>
    /// Adds a message that could not be sent via the entity of this subqueue. Takes the lock of the subqueue. Changes nothing when there
    /// is no memory for it.
    /// </summary>
    internal void AddFailedTransfer(EncodedMessage message, in ForwardedValues values, long now)
    {
        lock (_lock)
        {
            if (!_isDeleted)
            {
                _store.Reserve();
                var record = CreateRecord(message, values, now);

                // The entity that sends it holds the chunks of a large one until this has returned.
                _size.Add(message.Length, StoredMessage.OwnedOverhead + message.GetChunkOverhead(withChunks: false));
                message.HoldChunks(_size.Memory, isReserved: false);
                _store.Add(record, StoredState.Ready);
                DispatchAndMarkAccessed(now);
            }
        }
    }

    /// <summary>
    /// Claims the first ready message for its <see cref="EntityForwarder"/>. Returns false when there is none, or when messages no
    /// longer leave. Expired messages are removed or dead-lettered instead. Called under the lock, and followed by
    /// <see cref="UpdateTimers"/> when the entity has messages that expire.
    /// </summary>
    /// <remarks>Whatever fails for lack of memory comes before the change, so that no message is claimed without the caller knowing.</remarks>
    internal bool TryClaimTransfer(long now, out ClaimedMessage transfer)
    {
        transfer = default;
        if (CurrentDestination is not { } destination)
        {
            return false;
        }

        long number;
        for (var expired = 0; ; expired++)
        {
            if (!_store.TryFindReady(out number))
            {
                return false;
            }

            if (GetExpiryTicks(number) > now)
            {
                break;
            }

            if (expired == MessageExpiry.GroupSize)
            {
                // The dispatch that continues wakes the forwarder again.
                _expiry!.OnDispatchStopped();
                return false;
            }

            Expire(number);
        }

        ref readonly var stored = ref _store[number];
        var credit = stored.GetForwardingCredit();
        if (_sessions is not null)
        {
            credit = credit with { Returned = credit.Returned + MemoryOverhead.SessionMessage };
        }

        var values = stored.Forwarded with { Credit = credit };
        if (values.EnqueuedSequenceNumber == 0)
        {
            values = values with { EnqueuedSequenceNumber = number };
        }

        if (Kind == EntityKind.DeadLetterQueue)
        {
            values = values with { DeadLetterSource = _parent!.Path };
        }

        transfer = new ClaimedMessage(number, stored.Message, destination, values, Options: null);
        _store.SetState(number, StoredState.Transferring);
        _sessions?.SetAside(number);

        return true;
    }

    /// <summary>Removes a claimed message that its destination has. Called under the lock.</summary>
    internal void RemoveTransferred(long number)
    {
        if (!_isDeleted)
        {
            RemoveMessage(number);
        }
    }

    /// <summary>
    /// Makes a claimed message ready again, unless it has left the entity. Returns false when the entity was deleted. Called under
    /// the lock.
    /// </summary>
    internal bool ReturnTransfer(long number, long now)
    {
        if (_isDeleted)
        {
            return false;
        }

        // The run can have failed after the message moved to a subqueue.
        if (!_store.TryGetState(number, out var state) || state != StoredState.Transferring)
        {
            return true;
        }

        // The entity can have consumers again, when it no longer forwards.
        MakeReady(number, now);
        DispatchAndMarkAccessed(now);

        return true;
    }

    /// <summary>
    /// Moves a claimed message to a subqueue. This is the only place that chooses which one. Returns false when it did not move,
    /// because the entity was deleted or a defect threw an exception, which is logged. Called without a lock.
    /// </summary>
    /// <exception cref="OutOfMemoryException">The message is still claimed, so the caller can try again.</exception>
    /// <remarks>
    /// Unconfirmed, see docs/compatibility.md: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-dead-letter-queues
    /// names both subqueues. A message in the dead-letter subqueue can only go to the other one.
    /// </remarks>
    /// <param name="number">The number of the message.</param>
    /// <param name="message">The message with the reason.</param>
    /// <param name="isUndeliverable">The value of <see cref="TransferFailure.IsUndeliverable"/>.</param>
    /// <param name="now">The time in UTC ticks.</param>
    internal bool FailTransfer(long number, EncodedMessage message, bool isUndeliverable, long now)
    {
        var target = isUndeliverable && DeadLetterQueue is not null ? DeadLetterQueue : GetTransferDeadLetterQueue();
        var isMoved = false;
        try
        {
            lock (_lock)
            {
                if (_isDeleted || target is null)
                {
                    return false;
                }

                MoveToSubqueue(target, number, message, now);
                isMoved = true;
            }
        }
        catch (Exception exception) when (exception is not OutOfMemoryException)
        {
            // As in DeadLetter: this runs on the thread pool, where an exception would end the process.
            BrokerLog.DeadLetteringFailed(_logger, exception, number, Path);
        }

        _expiry?.UpdateTimer();
        target?.UpdateTimers();

        return isMoved;
    }

    /// <summary>
    /// Finishes what expiry left for after the lock, and passes changes to the timers of this entity and its subqueues. Every
    /// operation that can dispatch or change a timer ends with it. Called without any broker lock.
    /// </summary>
    internal void UpdateTimers()
    {
        // First, because it can deliver messages, which starts their locks.
        _expiry?.Complete();
        _locks.UpdateTimer();
        Duplicates?.UpdateTimer();
        _schedule?.UpdateTimer();
        _forwarder?.UpdateTimer();
        _transfers?.UpdateTimer();
        DeadLetterQueue?.UpdateTimers();
        _transferDeadLetterQueue?.UpdateTimers();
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

            // Under the locks of all three, so that a message on its way from one to another is counted once.
            (long Count, long SizeInBytes) deadLetters;
            (long Count, long SizeInBytes) failed;
            lock (DeadLetterQueue!._lock)
            {
                deadLetters = DeadLetterQueue.GetContent();
                failed = _transferDeadLetterQueue?.GetContent() ?? default;
            }

            var (viaCount, viaSize) = _transfers?.Waiting ?? default;

            // Messages that nobody can receive, because they only wait to leave, are not active.
            var leaving = _store.TransferringCount + (ForwardingTarget is null ? 0 : _store.ReadyCount);

            return new EntityRuntimeInfo(
                ActiveMessageCount: _store.Count - _store.ScheduledCount - leaving,
                deadLetters.Count,
                ScheduledMessageCount: _store.ScheduledCount,
                TransferMessageCount: leaving + viaCount,
                TransferDeadLetterMessageCount: failed.Count,
                _store.SizeInBytes + deadLetters.SizeInBytes + failed.SizeInBytes + viaSize,
                SubscriptionCount: 0,
                _times.CreatedAt,
                _times.UpdatedAt,
                _times.AccessedAt);
        }
    }

    /// <summary>The number of messages and their encoded size. Takes the lock.</summary>
    internal (long Count, long SizeInBytes) GetContent()
    {
        lock (_lock)
        {
            return (_store.Count, _store.SizeInBytes);
        }
    }

    /// <summary>
    /// Returns the counts of a queue or subscription for metrics. Takes no lock, so that reading metrics never delays messages.
    /// While messages move between two states, the counts can be a little apart.
    /// </summary>
    internal EntityMessageCounts GetMessageCounts()
    {
        var store = Volatile.Read(ref _store);
        var scheduled = store.ScheduledCount;
        var deferred = store.DeferredCount;

        return new EntityMessageCounts(
            Path, Math.Max(store.Count - scheduled - deferred, 0), scheduled, deferred,
            DeadLetterQueue!.GetStoredCount() + (_transferDeadLetterQueue?.GetStoredCount() ?? 0));
    }

    /// <summary>The number of messages in any state. Takes no lock, for metrics.</summary>
    internal long GetStoredCount() => Volatile.Read(ref _store).Count;

    /// <summary>
    /// Stores the copies that a topic made for this subscription, in order. They are already accepted and their size is reserved.
    /// When the subscription was deleted or stopped collecting meanwhile, it gives up their size instead. Without memory for all of them,
    /// it stores none, and the caller still has them.
    /// </summary>
    /// <remarks>
    /// Called without a lock. Takes the lock of the subscription, and inside it that of the subqueue when it gets some of the copies.
    /// </remarks>
    /// <param name="copies">The copies. Does not keep the span.</param>
    /// <param name="firstNumber">The number in the topic of the first message of the batch.</param>
    /// <param name="forwarded">What the messages brought from another entity.</param>
    /// <param name="now">When the topic accepted the messages, or when they became active, in UTC ticks.</param>
    /// <param name="activated">The values of each message of the batch when they were scheduled. Otherwise empty.</param>
    internal void AddCopies(
        ReadOnlySpan<TopicCopy> copies, long firstNumber, in ForwardedValues forwarded, long now,
        ReadOnlySpan<ActivatedValues> activated = default)
    {
        var deadLettered = 0;
        foreach (ref readonly var copy in copies)
        {
            deadLettered += copy.IsDeadLettered ? 1 : 0;
        }

        bool isCollecting;
        lock (_lock)
        {
            isCollecting = CanCollect;
            if (isCollecting)
            {
                var first = _store.NextNumber;
                if (deadLettered == 0)
                {
                    StoreCopies(copies, isDuplicate: default, firstNumber, forwarded, now, activated);
                }
                else
                {
                    // Nobody may receive one of them before all are stored.
                    lock (DeadLetterQueue!._lock)
                    {
                        StoreCopies(copies, isDuplicate: default, firstNumber, forwarded, now, activated);
                        DeadLetterQueue.DispatchAndMarkAccessed(now);
                    }
                }

                MakeSessionsReady(first, now);
                DispatchSent(now);
            }
        }

        if (!isCollecting)
        {
            DropCopies(copies);
            return;
        }

        UpdateTimers();
        if (deadLettered > 0)
        {
            LogStoredDeadLettered(deadLettered);
        }
    }

    /// <summary>Whether a subscription still gets the messages of its topic. Read under the lock.</summary>
    private bool CanCollect => !_isDeleted && IsCollecting;

    /// <summary>Lets go of copies that <see cref="AddCopies"/> did not store. Called without a lock, or under any.</summary>
    internal void DropCopies(ReadOnlySpan<TopicCopy> copies)
    {
        foreach (ref readonly var copy in copies)
        {
            copy.Drop(_sessions is not null, _size);
        }
    }

    /// <summary>
    /// Stores copies in the subscription and its dead-letter subqueue, or none of them when there is no memory. The caller makes those of
    /// sessions ready, and dispatches. Called under the lock, and under that of the subqueue if it gets some of the copies.
    /// </summary>
    /// <param name="copies">The copies. Afterwards, the entities hold them instead of the caller.</param>
    /// <param name="isDuplicate">One value per message of the batch. The copies of duplicates are skipped. Empty when there are none.</param>
    /// <param name="firstNumber">The number in the topic of the first message of the batch.</param>
    /// <param name="forwarded">What the messages brought from another entity.</param>
    /// <param name="now">The time in UTC ticks.</param>
    /// <param name="activated">See <see cref="AddCopies"/>.</param>
    private void StoreCopies(
        ReadOnlySpan<TopicCopy> copies, ReadOnlySpan<bool> isDuplicate, long firstNumber, in ForwardedValues forwarded, long now,
        ReadOnlySpan<ActivatedValues> activated)
    {
        var first = _store.NextNumber;
        var firstDeadLettered = DeadLetterQueue!._store.NextNumber;
        var count = 0;
        try
        {
            for (; count < copies.Length; count++)
            {
                ref readonly var copy = ref copies[count];
                if (!isDuplicate.IsEmpty && isDuplicate[copy.Index])
                {
                    continue;
                }

                var record = CreateRecord(copy, firstNumber, forwarded, now, activated);
                if (copy.IsDeadLettered)
                {
                    DeadLetterQueue._store.Reserve();
                    DeadLetterQueue._store.Add(record, StoredState.Ready);
                }
                else
                {
                    AddReady(record, copy.TimeToLive, copy.SessionId);
                }
            }
        }
        catch (OutOfMemoryException)
        {
            RemoveCopies(copies[..count], isDuplicate, first, firstDeadLettered);
            throw;
        }
    }

    /// <summary>
    /// Undoes <see cref="StoreCopies"/>, so that the caller has the copies again with what is reserved for them. Needs no memory. Called
    /// under the same hold of the locks.
    /// </summary>
    private void RemoveCopies(ReadOnlySpan<TopicCopy> copies, ReadOnlySpan<bool> isDuplicate, long first, long firstDeadLettered)
    {
        // Removing the messages lets go of the copies, so hold them once more before.
        var hasDeadLettered = false;
        foreach (ref readonly var copy in copies)
        {
            if (isDuplicate.IsEmpty || !isDuplicate[copy.Index])
            {
                hasDeadLettered |= copy.IsDeadLettered;
                copy.Payload.Hold();
                _size.Add(0, copy.GetOverhead(_sessions is not null));
            }
        }

        RemoveAddedFrom(first);
        if (hasDeadLettered)
        {
            // Not without any, because the caller does not have the lock of the subqueue then.
            DeadLetterQueue!.RemoveAddedFrom(firstDeadLettered);
        }
    }

    /// <summary>
    /// Moves a message to the dead-letter subqueue, with a reason and a description as application properties. Null adds none.
    /// </summary>
    /// <remarks>
    /// Called without a lock. The caller has made sure that nobody else can receive or remove the message: it is in the state
    /// <see cref="StoredState.Locked"/>, but has no lock token. Does nothing when the entity was deleted meanwhile.
    /// </remarks>
    internal void DeadLetter(long sequenceNumber, EncodedMessage message, string? reason, string? description)
    {
        message = DeadLettering.AddReason(message, reason, description, _rewriter, _reasonLog);
        var now = GetNow();
        try
        {
            lock (_lock)
            {
                if (_isDeleted)
                {
                    return;
                }

                Debug.Assert(_store.TryGetState(sequenceNumber, out var state) && state == StoredState.Locked, "The message is not reserved.");
                MoveToSubqueue(DeadLetterQueue!, sequenceNumber, message, now);
            }

            BrokerLog.DeadLettered(_logger, sequenceNumber, Path, reason);
        }
        catch (Exception exception)
        {
            // Not thrown again: a timer can be the caller, and would end the process with all messages.
            BrokerLog.DeadLetteringFailed(_logger, exception, sequenceNumber, Path);

            if (exception is OutOfMemoryException)
            {
                ReturnUnmoved(sequenceNumber, now);
            }
        }

        // Not all timers, because expiry itself calls this method.
        _expiry?.UpdateTimer();
        DeadLetterQueue!.UpdateTimers();
    }

    /// <summary>
    /// Makes a message available again that could not move to the dead-letter subqueue. It would otherwise stay locked for ever. The
    /// next dispatch, after <see cref="LockTimer.RetryDelay"/>, expires it again if its time is over. One that failed too often gets
    /// one more delivery. Needs no memory. Called without a lock.
    /// </summary>
    private void ReturnUnmoved(long number, long now)
    {
        lock (_lock)
        {
            if (_store.TryGetState(number, out var state) && state == StoredState.Locked)
            {
                _store.SetState(number, StoredState.Ready);
                _sessions?.MakeReady(number, now);
                _locks.RetryAt(now + LockTimer.RetryDelay.Ticks);
            }
        }

        _locks.UpdateTimer();
    }

    // Without the reason of the client, which can contain anything. Called without a lock.
    private void LogDeadLetteredByReceiver(long number) => BrokerLog.DeadLettered(_logger, number, Path, "a receiver asked for it");

    /// <summary>Logs how many expired messages were removed. Called without a lock.</summary>
    internal void LogExpiredRemoved(int count) => BrokerLog.ExpiredRemoved(_logger, count, Path);

    /// <summary>Implements <see cref="IConsumer.UpdateCredit"/>.</summary>
    internal void UpdateCredit(Consumer consumer, uint credit, bool drain)
    {
        var now = credit > 0 ? GetNow() : GetActivityTime();
        bool isDone;
        lock (_lock)
        {
            if (consumer.IsClosed)
            {
                return;
            }

            RecordEndOfReceive(consumer, now);
            SetCredit(consumer, credit);
            if (credit > 0)
            {
                // A request to receive is an access, also when there is no message for it.
                RecordAccess(now);
                Dispatch(now);
            }

            isDone = !drain || TryEndDrain(consumer);
        }

        UpdateTimers();
        while (!isDone)
        {
            lock (_lock)
            {
                isDone = consumer.IsClosed || TryEndDrain(consumer);
            }

            if (!isDone)
            {
                UpdateTimers();
            }
        }
    }

    /// <summary>
    /// Ends a drain, unless the dispatch stopped at too many expired messages and the consumer can still receive what is behind
    /// them. <see cref="UpdateTimers"/> then continues the dispatch. Called under the lock.
    /// </summary>
    private bool TryEndDrain(Consumer consumer)
    {
        // A blocked sink does not delay the end of the drain: nothing more can be delivered now, and the messages stay available.
        if (_expiry is { IsDispatchStopped: true } && consumer is { Credit: > 0, IsBlocked: false })
        {
            return false;
        }

        SetCredit(consumer, 0);
        consumer.Sink.OnDrained();

        return true;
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
            Resume(consumer);
            DispatchAndMarkAccessed(now);
        }

        UpdateTimers();
    }

    /// <summary>Implements <see cref="IConsumer.Close"/>.</summary>
    internal void Close(Consumer consumer)
    {
        var now = GetActivityTime();
        lock (_lock)
        {
            RecordEndOfReceive(consumer, now);

            // Messages that this consumer holds in peek-lock stay locked until they are settled or their locks end.
            RemoveConsumer(consumer);
        }

        _expiry?.UpdateTimer();
    }

    /// <summary>
    /// Returns the time in UTC ticks. Never called under a lock: a clock that a test controls can run timer callbacks in this
    /// call, and those take entity locks.
    /// </summary>
    internal long GetNow() => _clock.GetUtcNow().UtcTicks;

    /// <summary>
    /// Returns the time for an operation that needs it only for <see cref="RecordActivity"/>, or zero, which records nothing, when
    /// neither the entity nor its topic can become idle. An update that changes that is an activity itself. Called without a lock.
    /// </summary>
    private long GetActivityTime() =>
        Settings.IdleTimeout is not null || (_parent ?? this).Topic?.IdleTimeout is not null ? GetNow() : 0;

    /// <summary>Checks that the entity was not deleted. Called under the lock.</summary>
    internal BrokerError CheckExists() => _isDeleted ? EntityErrors.NotFound(Path) : default;

    /// <summary>
    /// Checks that messages can be received. The status of an entity does not apply to its subqueue. Called under the lock.
    /// </summary>
    internal BrokerError CheckCanReceive() => CheckState(_parent is not null || _settings.CanReceive);

    /// <summary>
    /// Checks that clients can receive. Nobody can from an entity that forwards its messages, but they can be peeked. Called under
    /// the lock.
    /// </summary>
    /// <remarks>
    /// The code is unconfirmed, see docs/compatibility.md. https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-auto-forwarding
    /// says only that it fails.
    /// </remarks>
    private BrokerError CheckCanAddReceiver()
    {
        var error = CheckCanReceive();

        return error.IsSuccess && ForwardingTarget is { } target
            ? new BrokerError(
                BrokerErrorCode.NotAllowed, $"Messages cannot be received from '{Path}', because it forwards them to '{target}'.")
            : error;
    }

    /// <summary>
    /// Checks that a session can be accepted, or messages received by number or deleted, and counts it as an access. The caller
    /// then reports the result to <see cref="RecordReceive"/>. Called under the lock.
    /// </summary>
    internal BrokerError StartReceive(long now)
    {
        var error = CheckCanAddReceiver();
        if (error.IsSuccess)
        {
            _times.MarkAccessed(EntityTimes.ToMilliseconds(now));
        }

        return error;
    }

    /// <summary>
    /// Records an activity when a receive succeeded or found nothing, but not when it was refused. Called under the lock.
    /// </summary>
    internal void RecordReceive(BrokerError error, long now)
    {
        if (error.IsSuccess || error.Code is BrokerErrorCode.Timeout or BrokerErrorCode.MessageNotFound)
        {
            RecordActivity(now);
        }
    }

    /// <summary>Gives a consumer a turn if it can receive messages. Called under the lock, and followed by a dispatch.</summary>
    internal void Resume(Consumer consumer) => SetCredit(consumer, consumer.Credit);

    /// <summary>
    /// Records an activity when a consumer that could receive messages is about to change, because it kept the entity in use until
    /// now. Called under the lock.
    /// </summary>
    internal void RecordEndOfReceive(Consumer consumer, long now)
    {
        if (consumer is { IsClosed: false, Credit: > 0 })
        {
            RecordActivity(now);
        }
    }

    /// <summary>Removes a consumer, without telling it. Does nothing when it was removed. Called under the lock.</summary>
    internal void RemoveConsumer(Consumer consumer)
    {
        consumer.IsClosed = true;
        SessionManager.Disconnect(consumer);
        _waiting.Remove(consumer);
        _consumers.Remove(consumer);
        if (!IsListenedTo)
        {
            _expiry?.StopTimer();
        }
    }

    /// <summary>
    /// Expires what is due before a client receives by number, accepts a session or deletes messages. Does nothing when the status
    /// does not let it receive. Called without a lock.
    /// </summary>
    internal void ExpireBeforeReceive()
    {
        if (_settings.CanReceive)
        {
            _expiry?.ExpireDue();
        }
    }

    /// <summary>
    /// Removes expired messages to make room for others, also when nobody listens. Returns whether there were any. Called without a
    /// lock.
    /// </summary>
    /// <remarks>Dead-lettering a message frees nothing, because the subqueue counts towards the same limits.</remarks>
    internal bool RemoveExpired() => !_settings.DeadLettersExpired && _expiry is { } expiry && expiry.ExpireDue();

    /// <summary>Whether a message is here, in any state. Called under the lock.</summary>
    internal bool IsStored(long number) => _store.TryGetState(number, out _);

    /// <summary>
    /// Expires a message whose time has come, unless it is in a state in which it cannot expire. Called under the lock.
    /// </summary>
    internal bool TryExpire(long number)
    {
        // A locked message is checked again when it returns, and a deferred one when somebody asks for it.
        if (!_store.TryGetState(number, out var state) || state != StoredState.Ready)
        {
            return false;
        }

        Expire(number);

        return true;
    }

    /// <summary>Continues a dispatch that stopped at too many expired messages. Called under the lock.</summary>
    internal void ContinueDispatch(long now) => DispatchAndMarkAccessed(now);

    /// <summary>
    /// Makes a message that has no lock available again at its original position, or deferred again. One that has expired is
    /// removed or dead-lettered instead. Changes nothing when there is no memory for it. Called under the lock.
    /// </summary>
    internal void MakeReady(long number, long now)
    {
        if (_store[number].IsDeferred)
        {
            _store.SetState(number, StoredState.Deferred);
            return;
        }

        if (GetExpiryTicks(number) <= now)
        {
            Expire(number);
            return;
        }

        _store.SetState(number, StoredState.Ready);
        _sessions?.MakeReady(number, now);

        // Not every caller dispatches, because the end of a session lock gives a consumer nothing to do.
        WakeForwarder();
    }

    /// <summary>
    /// Makes a message without a lock available again after a failed delivery. When it failed too often, it keeps its state
    /// instead, so that nobody receives it, and <see cref="Finish"/> dead-letters it. When it has also expired, only that counts.
    /// Changes nothing when there is no memory for it, so call it before the lock of the message is removed. Called under the lock.
    /// </summary>
    /// <remarks>
    /// A deferred message is deferred again, however often it failed. That is unconfirmed: see docs/compatibility.md.
    /// </remarks>
    internal void CountFailedDelivery(long number, long now, ref FollowUp followUp)
    {
        ref var stored = ref _store[number];
        var kind = GetReturn(number, isFailure: true, now);
        ReserveReturn(kind, ref followUp);
        stored.DeliveryCount++;
        if (kind == ReturnKind.Exhausted)
        {
            followUp.DeadLetter(new ExhaustedMessage(number, stored.Message, Settings.MaxDeliveryCount));
            return;
        }

        MakeReady(number, now);
    }

    /// <summary>
    /// Returns what becomes of a message that <see cref="MakeReady"/> or, after a failure, <see cref="CountFailedDelivery"/> returns.
    /// Called under the lock.
    /// </summary>
    internal ReturnKind GetReturn(long number, bool isFailure, long now)
    {
        ref readonly var stored = ref _store[number];
        if (stored.IsDeferred)
        {
            return ReturnKind.Available;
        }

        if (GetExpiryTicks(number) <= now)
        {
            return ReturnKind.Expired;
        }

        return isFailure && DeadLetterQueue is not null && stored.DeliveryCount + 1 >= Settings.MaxDeliveryCount
            ? ReturnKind.Exhausted
            : ReturnKind.Available;
    }

    /// <summary>Gets the memory for messages that return, so that returning them cannot fail. Called under the lock.</summary>
    internal void ReserveReturns(int exhausted, int expired, ref FollowUp followUp)
    {
        if (exhausted > 0)
        {
            followUp.Reserve(exhausted);
        }

        if (expired > 0 && _settings.DeadLettersExpired)
        {
            _expiry!.ReserveSetAside(expired);
        }
    }

    private void ReserveReturn(ReturnKind kind, ref FollowUp followUp) =>
        ReserveReturns(kind == ReturnKind.Exhausted ? 1 : 0, kind == ReturnKind.Expired ? 1 : 0, ref followUp);

    /// <summary>Does what an operation leaves for after the lock. Called without any broker lock.</summary>
    internal void Finish(in FollowUp followUp)
    {
        if (followUp.Exhausted is { } exhausted)
        {
            foreach (var message in exhausted)
            {
                DeadLetter(
                    message.SequenceNumber, message.Message,
                    DeadLettering.MaxDeliveryCountExceeded, DeadLettering.DescribeMaxDeliveryCount(message.MaxDeliveryCount));
            }
        }

        UpdateTimers();
        if (followUp.Closed is { } closed)
        {
            foreach (var consumer in closed)
            {
                consumer.Sink.OnClosed(new BrokerError(BrokerErrorCode.SessionLockLost));
            }
        }
    }

    private static BrokerError CheckSettle(in Settlement settlement) => settlement switch
    {
        { Kind: SettlementKind.Release, PropertiesToModify.Count: > 0 } =>
            new BrokerError(BrokerErrorCode.InvalidArgument, "Releasing a message cannot change its properties."),
        _ => default,
    };

    private static IReadOnlyList<PropertyChange>? GetChanges(in Settlement settlement) => settlement.Kind switch
    {
        SettlementKind.Abandon or SettlementKind.Defer => DeadLettering.GetChanges(settlement.PropertiesToModify, null, null),
        SettlementKind.DeadLetter =>
            DeadLettering.GetChanges(settlement.PropertiesToModify, settlement.DeadLetterReason, settlement.DeadLetterDescription),
        _ => null,
    };

    /// <summary>Counts a send that ends with this error, and logs when the entity is full. Called without a lock.</summary>
    private void RecordRefusal(BrokerErrorCode code) => _size.RecordRefusal(code, Path, MaxSizeInBytes, _clocks.Connection, _logger);

    private BrokerError CheckSend(in SendOptions options) => _sessions is null ? default : SessionManager.CheckSend(options.SessionId);

    /// <summary>
    /// Whether a scheduled time schedules a message. One that has passed does not, for example when a message is received and sent
    /// again.
    /// </summary>
    internal static bool IsInFuture(DateTimeOffset? scheduledTime, long now) => scheduledTime is { } time && time.UtcTicks > now;

    /// <summary>
    /// Whether a message goes to the dead-letter subqueue as soon as it is sent. A scheduled one with a large header follows at its
    /// scheduled time, so that it can be cancelled until then.
    /// </summary>
    private static bool IsDeadLetteredAtOnce(EncodedMessage message, in SendOptions options, long now) =>
        DeadLettering.IsHeaderTooLarge(message) && !IsInFuture(options.ScheduledEnqueueTime, now);

    /// <summary>
    /// Returns the overhead of a message that is sent. One that is dead-lettered at once stays out of its session, as in
    /// <see cref="AddSent"/>.
    /// </summary>
    private int GetOverhead(in SendOptions options, bool isDeadLetteredAtOnce) =>
        StoredMessage.OwnedOverhead
        + (_sessions is not null && !isDeadLetteredAtOnce && options.SessionId is { } id ? MemoryOverhead.GetSessionMessage(id) : 0);

    /// <summary>
    /// Reserves room for messages, unless there is an error already. Called without a lock, so whoever then finds that they cannot
    /// be stored gives it back.
    /// </summary>
    private bool TryReserve(long bytes, long overhead, ForwardingCredit? credit, ref BrokerError error)
    {
        if (!error.IsSuccess)
        {
            return false;
        }

        error = _size.TryReserve(bytes, overhead, MaxSizeInBytes, credit);
        if (!error.IsSuccess && RemoveExpired())
        {
            error = _size.TryReserve(bytes, overhead, MaxSizeInBytes, credit);
        }

        return error.IsSuccess;
    }

    /// <summary>Returns what storing the messages takes. A duplicate takes nothing.</summary>
    private (long Bytes, long Overhead) GetCharge(
        ReadOnlySpan<EnqueueItem> items, ReadOnlySpan<bool> isDuplicate, bool areChunksHeld, long now)
    {
        var bytes = 0L;
        var overhead = 0L;
        for (var i = 0; i < items.Length; i++)
        {
            if (isDuplicate.IsEmpty || !isDuplicate[i])
            {
                var message = items[i].Message;
                bytes += message.Length;
                overhead += GetOverhead(items[i].Options, IsDeadLetteredAtOnce(message, items[i].Options, now))
                    + message.GetChunkOverhead(withChunks: !areChunksHeld);
            }
        }

        return (bytes, overhead);
    }

    /// <summary>Marks the messages whose ids are known, when the entity looks for duplicates. Called without a lock.</summary>
    private void FindDuplicates(ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, long now)
    {
        if (Duplicates is null)
        {
            return;
        }

        lock (_lock)
        {
            Duplicates.Find(items, isDuplicate, now);
        }

        Duplicates.AfterFind?.Invoke();
    }

    private static BrokerError CheckNoSession(bool isNamed) =>
        isNamed ? new BrokerError(BrokerErrorCode.NotAllowed, "The entity does not require sessions.") : default;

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

        return error.IsSuccess ? CheckIsQueue() : error;
    }

    /// <summary>Checks that clients can send to this kind of entity.</summary>
    private BrokerError CheckIsQueue() => Kind switch
    {
        EntityKind.Queue => default,
        EntityKind.Subscription =>
            new BrokerError(BrokerErrorCode.NotAllowed, "Messages cannot be sent to a subscription. Send them to its topic."),
        _ => new BrokerError(BrokerErrorCode.NotAllowed, "Messages cannot be sent to a subqueue."),
    };

    private BrokerError CheckState(bool isEnabled) =>
        _isDeleted ? EntityErrors.NotFound(Path) : isEnabled ? default : EntityErrors.Disabled(Path);

    /// <summary>
    /// Follows new settings of this entity or of its parent: removes the consumers that it can no longer have, and forwards its
    /// messages if it has to. Called under the lock.
    /// </summary>
    private ClosedConsumers OnSettingsChanged()
    {
        StartForwarding();
        var reason = CheckCanAddReceiver();
        if (reason.IsSuccess)
        {
            return ClosedConsumers.None;
        }

        // Session locks stay, as those of messages do.
        _sessions?.EndWaits(reason);

        return RemoveConsumers(reason);
    }

    /// <summary>
    /// Creates the forwarder when the settings need one, and lets it handle the messages that are there. A forwarder that has no
    /// destination any more stays, but no longer waits for the old one. Called under the lock.
    /// </summary>
    private void StartForwarding()
    {
        if (ForwardingTarget is not null)
        {
            _forwarder ??= new EntityForwarder(_forwarding, this);
        }

        _forwarder?.OnSettingsChanged();
        WakeForwarder();
    }

    /// <summary>Lets the forwarder run when there is a message for it. Costs one check without one. Called under the lock.</summary>
    private void WakeForwarder()
    {
        if (_forwarder is not null && _store.ReadyCount > 0 && CurrentDestination is not null)
        {
            _forwarder.Wake();
        }
    }

    /// <summary>Removes everything from a deleted entity. Called without its lock.</summary>
    internal ClosedConsumers Clear()
    {
        MessageStore removed;
        ClosedConsumers closed;
        lock (_lock)
        {
            _isDeleted = true;

            // A link or a settlement can hold this object for a long time, so let go of the messages.
            removed = _store;
            _store = new MessageStore(_size);
            _locks.Clear();
            Duplicates?.Clear();
            _schedule?.Clear();
            _expiry?.Clear(_store);
            _forwarder?.Stop();
            _transfers?.Clear();
            _largeHeaders = null;
            var reason = EntityErrors.NotFound(Path);
            _sessions?.Clear(reason);
            closed = RemoveConsumers(reason);
        }

        // Nobody else can reach the old store.
        removed.ReleaseAll(isShared: (_parent ?? this).Kind == EntityKind.Subscription);

        return closed;
    }

    /// <summary>Removes every consumer. The caller notifies them after it has released all locks. Called under the lock.</summary>
    private ClosedConsumers RemoveConsumers(BrokerError reason)
    {
        Consumer[] consumers = [.. _consumers];
        foreach (var consumer in consumers)
        {
            RemoveConsumer(consumer);
        }

        return new ClosedConsumers(consumers, reason);
    }

    /// <summary>Returns the message of a valid lock token, for a settlement that changes its properties.</summary>
    private BrokerError TryRead(Guid lockToken, in Settlement settlement, out EncodedMessage? message)
    {
        var now = GetNow();
        BrokerError error;
        var followUp = default(FollowUp);
        lock (_lock)
        {
            error = Validate(lockToken, settlement, now, ref followUp, out var number);
            message = error.IsSuccess ? _store[number].Message : null;
        }

        Finish(followUp);
        return error;
    }

    /// <summary>
    /// Finds the message of a lock token and checks that it can be settled in this way. The first step of a settlement, and
    /// <see cref="Apply"/> is the second. Called under the lock.
    /// </summary>
    private BrokerError Validate(Guid lockToken, in Settlement settlement, long now, ref FollowUp followUp, out long number)
    {
        var error = ValidateLock(lockToken, settlement.SessionId, now, ref followUp, out number);

        return error.IsSuccess && settlement.Kind == SettlementKind.DeadLetter && DeadLetterQueue is null
            ? new BrokerError(BrokerErrorCode.NotAllowed, "A message in a subqueue cannot be dead-lettered.")
            : error;
    }

    /// <summary>
    /// Finds the message of a lock token. A lock whose time is over ends here if the timer has not rung yet, so the result does
    /// not depend on the timer. Called under the lock.
    /// </summary>
    private BrokerError ValidateLock(Guid lockToken, string? sessionId, long now, ref FollowUp followUp, out long number)
    {
        if (_isDeleted)
        {
            number = 0;
            return EntityErrors.NotFound(Path);
        }

        if (_sessions is not null)
        {
            return _sessions.Validate(lockToken, sessionId, now, ref followUp, out number);
        }

        if (_locks.TryGet(lockToken, out var found))
        {
            number = found.SequenceNumber;
            if (now < found.EndTicks)
            {
                return default;
            }

            CountFailedDelivery(number, now, ref followUp);
            _locks.Remove(lockToken);
            DispatchAndMarkAccessed(now);
        }
        else if (_locks.IsSuspended(lockToken))
        {
            number = 0;
            return SessionManager.CreateAlreadySettledError();
        }

        number = 0;
        return new BrokerError(BrokerErrorCode.MessageLockLost);
    }

    /// <summary>
    /// Settles a message whose lock is valid. Called under the lock. The lock stays when there is no memory for the change.
    /// </summary>
    private void Apply(Guid lockToken, long number, SettlementKind kind, EncodedMessage? changed, long now, ref FollowUp followUp)
    {
        // What needs memory comes before the end of the lock.
        if (kind == SettlementKind.DeadLetter)
        {
            MoveToSubqueue(DeadLetterQueue!, number, changed ?? _store[number].Message, now);
            EndLock(lockToken);
            return;
        }

        if (kind is SettlementKind.Release or SettlementKind.Abandon)
        {
            ReserveReturn(GetReturn(number, isFailure: kind == SettlementKind.Abandon, now), ref followUp);
        }

        if (changed is not null)
        {
            _store.Replace(number, changed);
        }

        EndLock(lockToken);
        Return(number, kind, now, ref followUp);
        if (kind is SettlementKind.Release or SettlementKind.Abandon)
        {
            DispatchAndMarkAccessed(now);
        }
    }

    /// <summary>
    /// Removes a message whose lock has just ended, or returns it, for every settlement except dead-lettering. The caller dispatches, and
    /// has called <see cref="ReserveReturns"/>. Called under the lock.
    /// </summary>
    private void Return(long number, SettlementKind kind, long now, ref FollowUp followUp)
    {
        switch (kind)
        {
            case SettlementKind.Complete:
                RemoveMessage(number);
                break;

            case SettlementKind.Release:
                MakeReady(number, now);
                break;

            case SettlementKind.Abandon:
                CountFailedDelivery(number, now, ref followUp);
                break;

            case SettlementKind.Defer:
                ref var deferred = ref _store[number];
                deferred.IsDeferred = true;
                deferred.DeliveryCount++;
                _store.SetState(number, StoredState.Deferred);
                break;

            default:
                throw new ArgumentOutOfRangeException(nameof(kind), kind, null);
        }
    }

    private void EndLock(Guid lockToken)
    {
        if (_sessions is null)
        {
            _locks.Remove(lockToken);
        }
        else
        {
            _sessions.EndDelivery(lockToken);
        }
    }

    private static StoredMessage CreateRecord(EncodedMessage message, in ForwardedValues forwarded, long now) =>
        new(message) { EnqueuedTicks = EntityTimes.ToMilliseconds(now), Forwarded = forwarded };

    private static StoredMessage CreateRecord(
        in TopicCopy copy, long firstNumber, in ForwardedValues forwarded, long now, ReadOnlySpan<ActivatedValues> activated)
    {
        var values = activated.IsEmpty ? forwarded : forwarded with { HopCount = activated[copy.Index].HopCount };

        return new StoredMessage(copy.Payload)
        {
            EnqueuedTicks = activated.IsEmpty ? EntityTimes.ToMilliseconds(now) : activated[copy.Index].EnqueuedTicks,
            Forwarded = values.EnqueuedSequenceNumber == 0 ? values with { EnqueuedSequenceNumber = firstNumber + copy.Index } : values,
        };
    }

    /// <summary>
    /// Stores a message, and returns its number. It is available at once, with two exceptions. A scheduled one waits for its time.
    /// Nobody can receive one that <see cref="IsDeadLetteredAtOnce"/>, and the caller calls <see cref="DeadLetterLargeHeaders"/> after the
    /// lock. The caller also calls <see cref="MakeSessionsReady"/>, dispatches, and updates the timers. Changes nothing when there is no
    /// memory. Called under the lock.
    /// </summary>
    private long AddSent(
        EncodedMessage message, in SendOptions options, in ForwardedValues forwarded, bool isDeadLetteredAtOnce, long now)
    {
        var record = CreateRecord(message, forwarded, now);
        long number;
        if (isDeadLetteredAtOnce)
        {
            ReserveLargeHeader();
            _store.Reserve();
            number = _store.Add(record, StoredState.Locked);
            _largeHeaders.Enqueue(number);
        }
        else
        {
            number = IsInFuture(options.ScheduledEnqueueTime, now)
                ? AddScheduled(record, options)
                : AddReady(record, options.TimeToLive, options.SessionId);
        }

        message.HoldChunks(_size.Memory, isReserved: !forwarded.AreChunksHeld);

        return number;
    }

    [MemberNotNull(nameof(_largeHeaders))]
    private void ReserveLargeHeader()
    {
        if (_largeHeaders is null)
        {
            AllocationFaults.BeforeAllocation();
            _largeHeaders = new Queue<long>();
        }

        Room.Ensure(_largeHeaders);
    }

    /// <summary>
    /// Removes every message from a number on, to undo what was added under this hold of the lock. Needs no memory. Called under the lock.
    /// </summary>
    private void RemoveAddedFrom(long first)
    {
        while (_store.TryFindNext(first, out var number))
        {
            RemoveAdded(number);
        }
    }

    private void RemoveAdded(long number)
    {
        if (IsScheduled(number))
        {
            _schedule!.Cancel(new ReadOnlySpan<long>(ref number));
        }
        else
        {
            RemoveMessage(number);
        }
    }

    /// <summary>
    /// Makes the messages available that were added under this hold of the lock, from a number on, when the entity requires sessions.
    /// After all of them are stored, because it can give a session to a caller that waits. The caller dispatches. Called under the lock.
    /// </summary>
    private void MakeSessionsReady(long first, long now)
    {
        if (_sessions is null)
        {
            return;
        }

        while (_store.TryFindReady(first, out var number))
        {
            _sessions.MakeReady(number, now);
            first = number + 1;
        }
    }

    /// <summary>
    /// Stores a message that waits for its scheduled time, and returns its number. Changes nothing when there is no memory. Called under
    /// the lock.
    /// </summary>
    /// <param name="record">The message.</param>
    /// <param name="options">What the sender asked for.</param>
    /// <param name="reservedNumber">A number that the client has already, or zero for the next one.</param>
    private long AddScheduled(StoredMessage record, in SendOptions options, long reservedNumber = 0)
    {
        var expiryTicks = ExpiryTime.Never;
        if (options.TimeToLive is { } timeToLive)
        {
            // The time-to-live starts at the scheduled time. Activate then applies that of the entity.
            var activationTicks = ScheduleTracker.GetEnqueuedTicks(options.ScheduledEnqueueTime.GetValueOrDefault().UtcTicks);
            record.HasOwnTimeToLive = true;
            expiryTicks = ExpiryTime.Calculate(timeToLive, TimeSpan.MaxValue, activationTicks);
        }

        // What needs memory comes before the message is stored.
        var number = reservedNumber == 0 ? _store.NextNumber : reservedNumber;
        _store.ReserveAt(number, expires: expiryTicks != ExpiryTime.Never);
        _schedule ??= new ScheduleTracker(_clock, ActivateScheduled, IsScheduled, RemoveMessage, _forwarding.TimerRetries);
        _schedule.Reserve();
        _sessions?.Add(number, options.SessionId!, isScheduled: true);
        if (reservedNumber == 0)
        {
            _store.Add(record, StoredState.Scheduled, expiryTicks);
        }
        else
        {
            _store.AddAt(number, record, StoredState.Scheduled, expiryTicks);
        }

        _schedule.Add(number, options.ScheduledEnqueueTime.GetValueOrDefault().UtcTicks);

        return number;
    }

    /// <summary>
    /// Stores a message that is available at once, and returns its number. The caller calls <see cref="MakeSessionsReady"/> and dispatches.
    /// Changes nothing when there is no memory. Called under the lock.
    /// </summary>
    /// <param name="message">The message.</param>
    /// <param name="timeToLive">Its own time-to-live, or null. That of the entity also applies.</param>
    /// <param name="sessionId">Its session. Not null when the entity requires sessions.</param>
    private long AddReady(StoredMessage message, TimeSpan? timeToLive, string? sessionId)
    {
        message.HasOwnTimeToLive = timeToLive is not null;
        var expiryTicks = ExpiryTime.Calculate(timeToLive, MaxTimeToLive, message.EnqueuedTicks);
        var isOfEntity = timeToLive is null || timeToLive >= MaxTimeToLive;

        // What needs memory comes before the message is stored.
        ReserveReady(expiryTicks, isOfEntity);
        _sessions?.Add(_store.NextNumber, sessionId!);
        var number = _store.Add(message, StoredState.Ready, expiryTicks);
        TrackExpiry(number, expiryTicks, isOfEntity);

        return number;
    }

    /// <summary>
    /// Gets the memory to store one message at the end and for a call of <see cref="TrackExpiry"/>, so that neither can fail. Called under
    /// the lock.
    /// </summary>
    private void ReserveReady(long expiryTicks, bool isOfEntity)
    {
        var expires = expiryTicks != ExpiryTime.Never;
        _store.Reserve(expires);
        if (expires)
        {
            _expiry ??= new MessageExpiry(this, _store, _clock, _expiryObserver, _forwarding.TimerRetries);
            _expiry.Reserve(expiryTicks, isOfEntity);
        }
    }

    /// <summary>
    /// Returns when a message that is not scheduled expires, or <see cref="ExpiryTime.Never"/>. Called under the lock.
    /// </summary>
    private long GetExpiryTicks(long number) => _expiry is null ? ExpiryTime.Never : _store.GetExpiryTicks(number);

    private void TrackExpiry(long number, long expiryTicks, bool isOfEntity)
    {
        if (expiryTicks != ExpiryTime.Never)
        {
            _expiry!.Add(number, expiryTicks, isOfEntity);
        }
    }

    /// <summary>
    /// Removes a message that has expired and that no receiver holds. When it has to be dead-lettered, it stays until
    /// <see cref="UpdateTimers"/>, and nobody can receive it meanwhile. Changes nothing when there is no memory for it. Called under the
    /// lock.
    /// </summary>
    private void Expire(long number)
    {
        if (_settings.DeadLettersExpired)
        {
            _expiry!.ReserveSetAside(1);
        }

        _expiry!.OnExpired();
        if (!_settings.DeadLettersExpired)
        {
            RemoveMessage(number);
            _expiry!.OnExpiredRemoved();
            return;
        }

        _store.SetState(number, StoredState.Locked);
        _sessions?.SetAside(number);
        _expiry.SetAside(new ExpiredMessage(number, _store[number].Message));
    }

    /// <summary>
    /// Expires the requested messages that are deferred and whose time has come. The request then does not find them. Called under
    /// the lock.
    /// </summary>
    private void ExpireDeferred(ReadOnlySpan<long> sequenceNumbers, Session? session, long now)
    {
        if (_expiry is null)
        {
            return;
        }

        foreach (var number in sequenceNumbers)
        {
            if (_store.TryGetState(number, out var state) && state == StoredState.Deferred && GetExpiryTicks(number) <= now
                && (_sessions is null || _sessions.IsInSession(number, session!)))
            {
                Expire(number);
            }
        }
    }

    /// <summary>Whether a message waits for its scheduled time. Called under the lock.</summary>
    private bool IsScheduled(long number) => _store.TryGetState(number, out var state) && state == StoredState.Scheduled;

    /// <summary>Makes every scheduled message active whose time has come. The callback of the timer.</summary>
    /// <remarks>
    /// The status of the entity does not matter, because the messages were accepted before. No limit applies either: they are
    /// already stored.
    /// </remarks>
    private void ActivateScheduled()
    {
        bool hasMore;
        do
        {
            var now = GetNow();
            var hasLargeHeader = false;
            try
            {
                lock (_lock)
                {
                    var count = 0;
                    try
                    {
                        while (count < ActivationGroupSize && _schedule!.TryGetDue(now, out var number, out var scheduledTicks))
                        {
                            hasLargeHeader |= Activate(number, scheduledTicks, now);

                            // Last, so that the message is found again when there was no memory for this.
                            _schedule.Take();
                            count++;
                        }
                    }
                    finally
                    {
                        // Also for those that became active before one that had no memory.
                        DispatchAndMarkAccessed(now);
                    }

                    hasMore = count == ActivationGroupSize;
                    if (!hasMore)
                    {
                        _schedule!.RestartTimer();
                    }
                }
            }
            finally
            {
                UpdateTimers();
                if (hasLargeHeader)
                {
                    DeadLetterLargeHeaders();
                }
            }
        }
        while (hasMore);
    }

    /// <summary>
    /// Moves a scheduled message to the end of the queue as if it had just been sent. Returns true when its header is too large, so that
    /// nobody can receive it: the caller then calls <see cref="DeadLetterLargeHeaders"/> after the lock. The caller also dispatches.
    /// Changes nothing when there is no memory. Called under the lock.
    /// </summary>
    private bool Activate(long number, long scheduledTicks, long now)
    {
        var enqueuedTicks = ScheduleTracker.GetEnqueuedTicks(scheduledTicks);
        ref readonly var stored = ref _store[number];
        if (DeadLettering.IsHeaderTooLarge(stored.Message))
        {
            ReserveLargeHeader();
            _store.Reserve();
            _largeHeaders.Enqueue(_store.MoveToEnd(number, enqueuedTicks, ExpiryTime.Never, StoredState.Locked));
            _sessions?.Remove(number);

            return true;
        }

        var expiryTicks = Math.Min(_store.GetExpiryTicks(number), ExpiryTime.Calculate(null, MaxTimeToLive, enqueuedTicks));
        var isOfEntity = !stored.HasOwnTimeToLive;
        ReserveReady(expiryTicks, isOfEntity);
        _sessions?.Activate(number, _store.NextNumber);
        var activated = _store.MoveToEnd(number, enqueuedTicks, expiryTicks, StoredState.Ready);
        TrackExpiry(activated, expiryTicks, isOfEntity);
        _sessions?.MakeReady(activated, now);

        return false;
    }

    /// <summary>
    /// Moves the messages whose header is too large to the dead-letter subqueue. Without memory for that, the timer of the locks tries
    /// again. Called without a lock.
    /// </summary>
    private void DeadLetterLargeHeaders()
    {
        while (TryGetLargeHeader(out var number, out var message))
        {
            message = DeadLettering.AddReason(
                message, DeadLettering.HeaderSizeExceeded, DeadLettering.HeaderSizeExceededDescription, _rewriter, _reasonLog);
            var now = GetNow();
            var isMoved = false;
            var hasMemory = true;
            try
            {
                lock (_lock)
                {
                    // Another thread can have moved it meanwhile.
                    if (_store.TryGetState(number, out _))
                    {
                        MoveToSubqueue(DeadLetterQueue!, number, message, now);
                        isMoved = true;
                    }
                }
            }
            catch (Exception exception)
            {
                // Not thrown again, as in DeadLetter.
                hasMemory = exception is not OutOfMemoryException;
                BrokerLog.DeadLetteringFailed(_logger, exception, number, Path);
                lock (_lock)
                {
                    if (!hasMemory)
                    {
                        _locks.RetryAt(now + LockTimer.RetryDelay.Ticks);
                    }
                    else if (_largeHeaders is { Count: > 0 } && _largeHeaders.Peek() == number)
                    {
                        // A defect, which would only come again.
                        _largeHeaders.Dequeue();
                    }
                }
            }

            if (isMoved)
            {
                BrokerLog.DeadLettered(_logger, number, Path, DeadLettering.HeaderSizeExceeded);
            }

            _locks.UpdateTimer();
            DeadLetterQueue!.UpdateTimers();
            if (!hasMemory)
            {
                return;
            }
        }
    }

    /// <summary>Finds the first message whose header is too large, and forgets those before it that have moved. Takes the lock.</summary>
    private bool TryGetLargeHeader(out long number, [NotNullWhen(true)] out EncodedMessage? message)
    {
        lock (_lock)
        {
            while (_largeHeaders is not null && _largeHeaders.TryPeek(out number))
            {
                if (_store.TryGetState(number, out _))
                {
                    message = _store[number].Message;
                    return true;
                }

                _largeHeaders.Dequeue();
            }

            // Messages like these are rare, so it keeps no memory for the next ones.
            _largeHeaders = null;
            number = 0;
            message = null;

            return false;
        }
    }

    /// <summary>Removes a message in any state. Called under the lock.</summary>
    internal void RemoveMessage(long number)
    {
        var expiryTicks = GetExpiryTicks(number);
        var wasOrdered = expiryTicks != ExpiryTime.Never && _store[number].HasOrderedDeadline;
        _store.Remove(number);
        _sessions?.Remove(number);
        if (expiryTicks != ExpiryTime.Never)
        {
            _expiry!.OnRemoved(expiryTicks, wasOrdered);
        }
    }

    /// <summary>
    /// Moves a message under both locks, so that it is always in exactly one of the two entities. Called under the lock
    /// of this entity, which comes before that of the subqueue. The caller updates the timer of the subqueue. Changes nothing when there
    /// is no memory for it.
    /// </summary>
    private void MoveToSubqueue(MessageEntity target, long number, EncodedMessage message, long now)
    {
        lock (target._lock)
        {
            CopyToSubqueue(target, number, message);
            RemoveMessage(number);
            target.DispatchAndMarkAccessed(now);
        }
    }

    /// <summary>
    /// Stores a message in a subqueue as well, and returns its number there. The caller removes one of the two under the same hold of both
    /// locks. Changes nothing when there is no memory. Called under both locks.
    /// </summary>
    private long CopyToSubqueue(MessageEntity target, long number, EncodedMessage message)
    {
        target._store.Reserve();
        var copy = _store[number].CopyWith(message, _size);
        copy.IsDeferred = false;
        copy.HasOwnTimeToLive = false;
        if (copy.EnqueuedSequenceNumber == 0)
        {
            copy.EnqueuedSequenceNumber = number;
        }

        // Without an expiry time, because messages in a subqueue never expire.
        return target._store.Add(copy, StoredState.Ready);
    }

    /// <summary>Ends every lock whose time is over. The callback of the timer.</summary>
    private void ExpireLocks()
    {
        bool hasMore;
        var hasLargeHeader = false;
        do
        {
            var now = GetNow();
            var followUp = default(FollowUp);
            try
            {
                lock (_lock)
                {
                    hasMore = EndLocks(now, ref followUp);
                    if (!hasMore)
                    {
                        _locks.RestartTimer();
                        hasLargeHeader = _largeHeaders is not null;
                    }
                }
            }
            finally
            {
                // Also when there was no memory for all of it. The messages of the locks that have ended are not found again.
                Finish(followUp);
            }
        }
        while (hasMore);

        if (hasLargeHeader)
        {
            // There was no memory to move them.
            DeadLetterLargeHeaders();
        }
    }

    /// <summary>
    /// Ends a group of locks whose time is over, and returns whether there can be more. Called under the lock.
    /// </summary>
    private bool EndLocks(long now, ref FollowUp followUp)
    {
        var count = 0;
        while (count < ExpiryGroupSize && _locks.TryGetEnded(now, out var token, out var number))
        {
            count++;
            if (_sessions is null)
            {
                CountFailedDelivery(number, now, ref followUp);
            }
            else
            {
                _sessions.Expire(number, now, ref followUp);
            }

            // Last, so that the lock is found again when there was no memory for this.
            _locks.Remove(token);
        }

        _locks.EndRetry();
        _sessions?.TellWaiters(now);
        DispatchAndMarkAccessed(now);
        return count == ExpiryGroupSize;
    }

    /// <summary>
    /// Locks or removes deferred messages, and writes them in the order of their numbers in the request. Changes nothing when it
    /// returns an error or when there is no memory for the locks. Called under the lock.
    /// </summary>
    private BrokerError ReceiveDeferred(
        ReadOnlySpan<long> sequenceNumbers, ReceiveMode mode, string? sessionId, Span<OutgoingDelivery> destination, long now,
        ref FollowUp followUp)
    {
        var error = StartReceive(now);
        Session? session = null;
        if (error.IsSuccess)
        {
            error = _sessions is null
                ? CheckNoSession(isNamed: sessionId is not null)
                : _sessions.CheckHeld(sessionId, holder: null, now, ref followUp, out session);
        }

        if (error.IsSuccess && sequenceNumbers.IsEmpty)
        {
            error = new BrokerError(BrokerErrorCode.InvalidArgument, "At least one sequence number is needed.");
        }

        if (error.IsSuccess)
        {
            ExpireDeferred(sequenceNumbers, session, now);
            error = DeferredMessages.Reserve(_store, sequenceNumbers, session, _sessions);
        }

        if (!error.IsSuccess)
        {
            return error;
        }

        if (mode == ReceiveMode.PeekLock)
        {
            ReserveDeferredLocks(sequenceNumbers);
        }

        var end = session?.Lock!.EndTicks ?? now + Settings.LockDuration.Ticks;
        for (var i = 0; i < sequenceNumbers.Length; i++)
        {
            var number = sequenceNumbers[i];
            var delivery = _store[number].ToDelivery(number, StoredState.Deferred, GetExpiryTicks(number));
            if (mode == ReceiveMode.ReceiveAndDelete)
            {
                destination[i] = delivery;
                RemoveMessage(number);
                continue;
            }

            Guid token;
            if (session is null)
            {
                token = Guid.NewGuid();
                _locks.Add(token, new MessageLock(number, end), following: sequenceNumbers.Length - i - 1);
            }
            else
            {
                token = _sessions!.DeliverDeferred(number, session.Lock!);
            }

            destination[i] = delivery with { LockToken = token, LockedUntil = new DateTimeOffset(end, TimeSpan.Zero) };
        }

        return default;
    }

    /// <summary>
    /// Gets the memory for the locks of all messages that <see cref="DeferredMessages.Reserve"/> has reserved, or returns them. After
    /// that, because a request can name any number of messages that do not exist.
    /// </summary>
    private void ReserveDeferredLocks(ReadOnlySpan<long> sequenceNumbers)
    {
        try
        {
            if (_sessions is null)
            {
                _locks.Reserve(sequenceNumbers.Length);
            }
            else
            {
                _sessions.ReserveDeliveries(sequenceNumbers.Length);
            }
        }
        catch (OutOfMemoryException)
        {
            DeferredMessages.Return(_store, sequenceNumbers);
            throw;
        }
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
    /// message it looks at nothing. Expired messages are removed or dead-lettered instead. Called under the lock.
    /// </summary>
    /// <remarks>
    /// The caller has changed something before, so this does not throw when there is no memory for a lock. The message stays ready, and
    /// the timer of the locks dispatches again after <see cref="LockTimer.RetryDelay"/>.
    /// </remarks>
    /// <param name="now">The time in UTC ticks at which message locks start.</param>
    /// <returns>Whether a consumer received a message.</returns>
    private bool Dispatch(long now)
    {
        // An entity that forwards has no consumers.
        WakeForwarder();
        if (_waiting.First is null)
        {
            return false;
        }

        var isDelivered = false;
        try
        {
            HandOver(now, ref isDelivered);
        }
        catch (OutOfMemoryException)
        {
            _locks.RetryAt(now + LockTimer.RetryDelay.Ticks);
        }

        if (isDelivered)
        {
            _size.Memory.RecordTraffic();
        }

        return isDelivered;
    }

    private void HandOver(long now, ref bool isDelivered)
    {
        var expired = 0;
        while (_waiting.First is { } consumer)
        {
            if (!TryFindReady(consumer, now, out var number))
            {
                if (_sessions is null)
                {
                    break;
                }

                // Its session has nothing for it. A new message in the session resumes it.
                _waiting.Remove(consumer);
                continue;
            }

            // Always checked here, because the timer can be late.
            var expiryTicks = GetExpiryTicks(number);
            if (expiryTicks <= now)
            {
                if (expired++ == MessageExpiry.GroupSize)
                {
                    _expiry!.OnDispatchStopped();
                    break;
                }

                Expire(number);
                continue;
            }

            if (!TryHandOver(consumer, number, expiryTicks, now))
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
    }

    private bool TryFindReady(Consumer consumer, long now, out long number) =>
        _sessions is null ? _store.TryFindReady(out number) : SessionManager.TryFindReady(consumer, now, out number);

    /// <summary>
    /// Dispatches after messages were stored. That is an access, except for a subscription: the .NET SDK documents that only
    /// receiving counts there. Called under the lock.
    /// </summary>
    /// <remarks>https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Administration/SubscriptionRuntimeProperties.cs</remarks>
    private void DispatchSent(long now)
    {
        _size.Memory.RecordTraffic();
        if (Dispatch(now) || Kind != EntityKind.Subscription)
        {
            RecordAccess(now);
        }
    }

    /// <summary>Records a send or a receive, which clients see as the time of the last access. Called under the lock.</summary>
    private void RecordAccess(long now)
    {
        _times.MarkAccessed(EntityTimes.ToMilliseconds(now));
        RecordActivity(now);
    }

    /// <summary>Dispatches after a message or a consumer became available again. Called under the lock.</summary>
    private void DispatchAndMarkAccessed(long now)
    {
        if (Dispatch(now))
        {
            RecordAccess(now);
        }
    }

    /// <summary>
    /// Offers a message to a consumer. The only place where the receive mode matters. A refused message stays ready.
    /// </summary>
    private bool TryHandOver(Consumer consumer, long number, long expiryTicks, long now)
    {
        var delivery = _store[number].ToDelivery(number, StoredState.Ready, expiryTicks);
        if (consumer.Mode == ReceiveMode.ReceiveAndDelete)
        {
            if (!consumer.Sink.TryDeliver(delivery))
            {
                return false;
            }

            RemoveMessage(number);
            return true;
        }

        // Before the consumer has the message, because nobody can take it back.
        var sessionLock = consumer.SessionLock;
        if (sessionLock is null)
        {
            _locks.Reserve();
        }
        else
        {
            _sessions!.ReserveDeliveries(1);
        }

        var token = sessionLock is null ? Guid.NewGuid() : _sessions!.CreateToken(consumer);
        var end = sessionLock?.EndTicks ?? now + Settings.LockDuration.Ticks;
        if (!consumer.Sink.TryDeliver(delivery with { LockToken = token, LockedUntil = new DateTimeOffset(end, TimeSpan.Zero) }))
        {
            return false;
        }

        _store.SetState(number, StoredState.Locked);
        if (sessionLock is null)
        {
            _locks.Add(token, new MessageLock(number, end));
        }
        else
        {
            _sessions!.OnDelivered(consumer, token);
        }

        return true;
    }
}
