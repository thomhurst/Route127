using System.Security.Cryptography;

namespace Route127.Azure.Broker;

/// <summary>One transaction: the operations that take effect together when it commits, in their order.</summary>
/// <remarks>
/// Its lock is taken before entity locks. Each operation holds it from the check that the transaction is active until it is part of
/// the transaction, so a commit, a rollback and a time-out find either all of an operation or nothing. As for an entity lock, no
/// clock or timer is called while it is held. Whoever ends the transaction does so with one change of its state, and then has the
/// operations alone.
/// </remarks>
internal sealed class BrokerTransaction : IBrokerTransaction
{
    /// <summary>The most messages that one transaction can send.</summary>
    /// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas</remarks>
    public const int MaxMessages = 100;

    private const string TooManyMessages = "Can't send more than 100 messages in a single transaction.";

    // Unconfirmed, see docs/compatibility.md. The text is from a comment in
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L354
    private const string SeveralGroups = "A transaction cannot span multiple top-level entities, such as queues or topics.";

    /// <summary>How long a transaction can stay active after its first operation.</summary>
    /// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-transactions</remarks>
    public static readonly TimeSpan TimeLimit = TimeSpan.FromMinutes(2);

    private readonly Lock _lock = new();
    private readonly TransactionManager _manager;
    private List<TransactionOperation> _operations = [];

    // The queue, or the topic with all of its subscriptions, that the first operation used.
    private object? _group;
    private PendingSends? _sends;
    private HashSet<long>? _cancelled;
    private int _messageCount;
    private State _state;
    private long _deadlineTicks = LockTimer.Never;
    private Links<BrokerTransaction> _watched;

    /// <summary>Creates an active transaction without operations.</summary>
    public BrokerTransaction(TransactionManager manager, object owner)
    {
        _manager = manager;
        Owner = owner;
        var id = RandomNumberGenerator.GetBytes(16);
        Id = id;
        Key = new Guid(id);
    }

    private enum State : byte
    {
        Active,

        /// <summary>It was discharged, or its owner ended.</summary>
        Ended,

        TimedOut,
    }

    /// <summary>The lock of the transaction. Only for tests that check what happens under it.</summary>
    internal Lock SyncRoot => _lock;

    /// <summary>The object that the transaction belongs to.</summary>
    public object Owner { get; }

    public ReadOnlyMemory<byte> Id { get; }

    /// <summary>The value of <see cref="Id"/>.</summary>
    public Guid Key { get; }

    /// <summary>
    /// When the time of the transaction is over, in UTC ticks, or <see cref="LockTimer.Never"/> before its first operation. Set once,
    /// before the transaction is watched.
    /// </summary>
    public long DeadlineTicks => Volatile.Read(ref _deadlineTicks);

    /// <summary>Whether the <see cref="TransactionManager"/> watches the time. It alone uses this member.</summary>
    public bool IsWatched => _watched.IsLinked;

    /// <summary>Whether the transaction must not commit. Read by whoever has ended it, after which it does not change.</summary>
    public bool IsCommitRefused { get; private set; }

    /// <summary>Whether a transaction belongs to a manager.</summary>
    public bool IsFrom(TransactionManager manager) => ReferenceEquals(_manager, manager);

    /// <summary>
    /// Starts an operation, and holds the lock of the transaction until the result is disposed. Called without any broker lock.
    /// </summary>
    /// <param name="transaction">What the caller got as the transaction.</param>
    /// <param name="group">The queue or topic that the entity belongs to.</param>
    /// <param name="messages">The number of messages that the operation sends.</param>
    /// <param name="now">The time in UTC ticks.</param>
    public static Entry Enter(IBrokerTransaction transaction, object group, int messages, long now) =>
        transaction is BrokerTransaction known
            ? new Entry(known, group, messages, now)
            : new Entry(new BrokerError(BrokerErrorCode.TransactionUnknown));

    /// <summary>Marks the messages whose ids an earlier message of a transaction has. Called without any broker lock.</summary>
    public static void FindDuplicates(IBrokerTransaction transaction, ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate)
    {
        if (transaction is BrokerTransaction known)
        {
            lock (known._lock)
            {
                known._sends?.FindDuplicates(items, isDuplicate);
            }
        }
    }

    /// <summary>
    /// Ends an active transaction, so that the caller can commit it or roll it back. The caller must also roll it back when this
    /// finds that its time is over. Any other error means that somebody else has ended it.
    /// </summary>
    public BrokerError TryEnd(long now, out bool isTimedOut)
    {
        lock (_lock)
        {
            isTimedOut = IsOver(now);
            if (isTimedOut)
            {
                _state = State.TimedOut;
            }

            var error = CheckActive();
            if (error.IsSuccess)
            {
                _state = State.Ended;
            }

            return error;
        }
    }

    /// <summary>
    /// Makes an active transaction unable to commit. Followed by <see cref="TransactionManager.UpdateTimer"/>, and called without any
    /// broker lock.
    /// </summary>
    public void RefuseCommit(long now)
    {
        lock (_lock)
        {
            if (_state == State.Active)
            {
                IsCommitRefused = true;
                StartTime(now);
            }
        }
    }

    /// <summary>Ends an active transaction whose time is over. The caller then rolls it back.</summary>
    public bool TryTimeOut(long now)
    {
        lock (_lock)
        {
            if (!IsOver(now))
            {
                return false;
            }

            _state = State.TimedOut;

            return true;
        }
    }

    /// <summary>Undoes every operation, the last one first. Called once, by whoever ended the transaction, without any broker lock.</summary>
    public void Rollback(long now) => Undo(TakeOperations(), now);

    /// <summary>
    /// Applies every operation in one step that nobody sees a part of, or undoes all of them and returns the reason. Called once, by
    /// whoever ended the transaction, without any broker lock.
    /// </summary>
    public BrokerError Commit(TimeProvider clock)
    {
        var operations = TakeOperations();
        if (operations.Count == 0)
        {
            return default;
        }

        TransactionCommit? commit = null;
        try
        {
            var start = clock.GetUtcNow().UtcTicks;
            foreach (var operation in operations)
            {
                operation.Prepare(start);
            }

            // Read again, because it also starts the locks of messages that are delivered at once, and the rules took time.
            commit = new TransactionCommit(clock.GetUtcNow().UtcTicks);
            var error = commit.Run(operations);
            if (!error.IsSuccess)
            {
                return new BrokerError(
                    BrokerErrorCode.TransactionRolledBack, $"The transaction was rolled back. {error.Detail ?? error.Code.ToString()}");
            }
        }
        finally
        {
            // Also after an exception, which a lack of memory or a defect can cause.
            if (commit is not { IsApplied: true })
            {
                Undo(operations, clock.GetUtcNow().UtcTicks);
            }
        }

        commit.Finish();
        foreach (var operation in operations)
        {
            operation.OnCommitted();
        }

        return default;
    }

    private static void Undo(List<TransactionOperation> operations, long now)
    {
        for (var i = operations.Count - 1; i >= 0; i--)
        {
            operations[i].Undo(now);
        }
    }

    /// <summary>Lets go of the operations, because a client can keep this object for longer.</summary>
    private List<TransactionOperation> TakeOperations()
    {
        lock (_lock)
        {
            var operations = _operations;
            _operations = [];
            _group = null;
            _sends = null;
            _cancelled = null;

            return operations;
        }
    }

    private bool IsOver(long now) => _state == State.Active && DeadlineTicks <= now;

    private BrokerError CheckActive() => _state switch
    {
        State.Active => default,
        State.TimedOut => new BrokerError(BrokerErrorCode.TransactionTimeout),
        _ => new BrokerError(BrokerErrorCode.TransactionUnknown),
    };

    /// <summary>Starts the time limit, unless it runs already. Called under the lock.</summary>
    private void StartTime(long now)
    {
        if (DeadlineTicks == LockTimer.Never)
        {
            Volatile.Write(ref _deadlineTicks, now + TimeLimit.Ticks);
            _manager.Watch(this);
        }
    }

    private BrokerError Start(object group, int messages, long now, out bool isTimedOut)
    {
        isTimedOut = IsOver(now);
        if (isTimedOut)
        {
            _state = State.TimedOut;
        }

        var error = CheckActive();
        if (!error.IsSuccess)
        {
            return error;
        }

        // Also when the operation fails, so that every transaction that was used ends.
        StartTime(now);
        if (_group is not null && !ReferenceEquals(_group, group))
        {
            return new BrokerError(BrokerErrorCode.NotAllowed, SeveralGroups);
        }

        return _messageCount + messages > MaxMessages ? new BrokerError(BrokerErrorCode.QuotaExceeded, TooManyMessages) : default;
    }

    /// <summary>The links in the list of the <see cref="TransactionManager"/>.</summary>
    internal readonly struct Watched : ILinks<BrokerTransaction>
    {
        public static ref Links<BrokerTransaction> Of(BrokerTransaction item) => ref item._watched;
    }

    /// <summary>One operation that becomes part of a transaction. Holds the lock of the transaction until it is disposed.</summary>
    internal readonly ref struct Entry
    {
        private readonly BrokerTransaction? _transaction;
        private readonly object? _group;
        private readonly int _messages;
        private readonly long _now;
        private readonly bool _isTimedOut;

        public Entry(BrokerError error) => Error = error;

        public Entry(BrokerTransaction transaction, object group, int messages, long now)
        {
            _transaction = transaction;
            _group = group;
            _messages = messages;
            _now = now;
            transaction._lock.Enter();
            Error = transaction.Start(group, messages, now, out _isTimedOut);
        }

        /// <summary>The reason why the transaction does not take the operation.</summary>
        public BrokerError Error { get; }

        /// <summary>The messages that the transaction sends to its group, or null when there are none yet.</summary>
        public PendingSends? Sends => _transaction!._sends;

        /// <summary>Whether the transaction cancels a scheduled message already.</summary>
        public bool IsCancelled(long number) => _transaction!._cancelled is { } cancelled && cancelled.Contains(number);

        /// <summary>Remembers the scheduled messages that the transaction cancels.</summary>
        public void AddCancelled(ReadOnlySpan<long> numbers)
        {
            ReserveCancelled(numbers.Length);
            foreach (var number in numbers)
            {
                _transaction!._cancelled!.Add(number);
            }
        }

        /// <summary>Gets the memory for a call of <see cref="AddCancelled"/>, so that it cannot fail.</summary>
        public void ReserveCancelled(int count) => Room.Ensure(_transaction!._cancelled ??= [], count);

        /// <summary>Gets the memory for one more operation, so that <see cref="Add"/> cannot fail.</summary>
        public void Reserve()
        {
            var operations = _transaction!._operations;
            Room.Ensure(ref operations);
        }

        /// <summary>Makes the operation part of the transaction. Called once, when nothing can fail any more.</summary>
        public void Add(TransactionOperation operation)
        {
            _transaction!._group = _group;
            _transaction._messageCount += _messages;
            if (operation is PendingSends sends)
            {
                if (_transaction._sends is not null)
                {
                    // The messages were added to the operation that is there.
                    return;
                }

                _transaction._sends = sends;
            }

            _transaction._operations.Add(operation);
        }

        public void Dispose()
        {
            if (_transaction is null)
            {
                return;
            }

            _transaction._lock.Exit();
            _transaction._manager.UpdateTimer();
            if (_isTimedOut)
            {
                _transaction._manager.EndTimedOut(_transaction, _now);
            }
        }
    }
}
