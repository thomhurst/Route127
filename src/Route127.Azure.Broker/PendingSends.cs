using System.Runtime.InteropServices;

namespace Route127.Azure.Broker;

/// <summary>A queue or topic that messages are sent to, or via, in a transaction. The members say under which lock they are called.</summary>
internal interface ITransactionTarget
{
    /// <summary>What one transaction can cover: the queue or topic itself, or the one that a subqueue or subscription belongs to.</summary>
    object TransactionGroup { get; }

    /// <summary>The lock of the entity.</summary>
    Lock SyncRoot { get; }

    /// <summary>Counts what the entity holds.</summary>
    EntitySize Size { get; }

    /// <summary>Null when the entity does not look for duplicates.</summary>
    DuplicateDetector? Duplicates { get; }

    /// <summary>Checks the options of a message. Called without a lock.</summary>
    BrokerError CheckOptions(in SendOptions options);

    /// <summary>Reserves room, or returns why there is none. Called without a lock.</summary>
    /// <param name="bytes">The encoded size.</param>
    /// <param name="overhead">The overhead, without the chunks that are counted since they arrived.</param>
    /// <param name="credit">See <see cref="ForwardedValues.ForReceived"/>.</param>
    BrokerError TryReserve(long bytes, long overhead, ForwardingCredit? credit);

    /// <summary>Counts and logs an operation that ends with an error of <see cref="TryReserve"/>. Called without any broker lock.</summary>
    void RecordRefusal(BrokerErrorCode code);

    /// <summary>Returns the message as the entity will store it. Called without a lock.</summary>
    EncodedMessage Prepare(EncodedMessage message, bool isScheduled);

    /// <summary>Returns what a message adds to the size of the entity while it waits for the commit.</summary>
    long GetSize(EncodedMessage message);

    /// <summary>
    /// Returns the overhead of a message while it waits for the commit, and afterwards. Includes its chunks, which nobody holds before
    /// the commit.
    /// </summary>
    long GetOverhead(in EnqueueItem item, bool isScheduled);

    /// <summary>Checks that the entity accepts messages. Called under its lock.</summary>
    BrokerError CheckCanSend();

    /// <summary>Uses the next sequence number for a scheduled message. Called under the lock.</summary>
    long ReserveNumber();

    /// <summary>Whether a message waits for its scheduled time. Called under the lock.</summary>
    bool IsScheduled(long number);

    /// <summary>Removes scheduled messages that are there. Called under the lock.</summary>
    void RemoveScheduled(ReadOnlySpan<long> numbers);

    /// <summary>Records that a client uses the entity. Called under the lock.</summary>
    void RecordActivity(long now);

    /// <summary>Adds a message that goes to another entity. Called under the lock.</summary>
    BrokerError AddTransfer(string destination, EncodedMessage message, in SendOptions options);

    /// <summary>Creates the operation for the messages that a transaction sends to the entity.</summary>
    PendingSends CreateSends();

    /// <summary>Names the entity as one that a commit changes.</summary>
    void Include(TransactionCommit commit);
}

/// <summary>
/// The messages that one transaction sends to its queue or topic. They are one operation, so that rules are evaluated for all of
/// them together. Changes only under the lock of the transaction, and later only by the thread that ends it.
/// </summary>
internal abstract class PendingSends(ITransactionTarget target) : TransactionOperation
{
    private readonly List<EnqueueItem> _immediate = [];
    private readonly List<EnqueueItem> _scheduled = [];
    private readonly List<long> _numbers = [];
    private HashSet<string>? _ids;

    // What the remembered ids will take. The detector takes it over, or releases it.
    private long _idCharge;

    /// <summary>The messages that become active at the commit.</summary>
    protected ReadOnlySpan<EnqueueItem> Immediate => CollectionsMarshal.AsSpan(_immediate);

    /// <summary>The messages that are scheduled.</summary>
    protected ReadOnlySpan<EnqueueItem> Scheduled => CollectionsMarshal.AsSpan(_scheduled);

    /// <summary>The numbers of <see cref="Scheduled"/>, which the client has already.</summary>
    protected ReadOnlySpan<long> ScheduledNumbers => CollectionsMarshal.AsSpan(_numbers);

    /// <summary>What is reserved for <see cref="Immediate"/>.</summary>
    protected (long Bytes, long Overhead) ImmediateCharge { get; private set; }

    /// <summary>What is reserved for <see cref="Scheduled"/>.</summary>
    protected (long Bytes, long Overhead) ScheduledCharge { get; private set; }

    /// <summary>
    /// Sends messages in a transaction. They are checked and get their room now, and become visible at the commit. Called without any
    /// broker lock.
    /// </summary>
    /// <param name="target">The queue or topic.</param>
    /// <param name="items">The messages, in order.</param>
    /// <param name="sequenceNumbers">Receives the number of a scheduled message, and zero for any other.</param>
    /// <param name="transaction">The transaction.</param>
    /// <param name="now">The time in UTC ticks.</param>
    public static BrokerError Send(
        ITransactionTarget target, ReadOnlySpan<EnqueueItem> items, Span<long> sequenceNumbers, IBrokerTransaction transaction, long now)
    {
        var error = default(BrokerError);
        foreach (ref readonly var item in items)
        {
            ArgumentNullException.ThrowIfNull(item.Message, nameof(items));
            if (error.IsSuccess)
            {
                error = target.CheckOptions(item.Options);
            }
        }

        var isDuplicate = new bool[items.Length];
        var prepared = new EnqueueItem[items.Length];
        var reserved = default((long Bytes, long Overhead));
        var refusal = default(BrokerError);
        if (error.IsSuccess)
        {
            // Before anything is reserved, because a duplicate needs no room.
            target.Duplicates?.FindRepetitions(items, isDuplicate);
            FindKnown(target, items, isDuplicate, transaction, now);
            for (var i = 0; i < items.Length; i++)
            {
                prepared[i] = items[i] with { Message = target.Prepare(items[i].Message, IsScheduled(items[i], now)) };
            }

            reserved = GetCharge(target, prepared, isDuplicate, now);
            error = refusal = target.TryReserve(reserved.Bytes, reserved.Overhead, ForwardedValues.ForReceived(items).Credit);
            if (!error.IsSuccess)
            {
                reserved = default;
            }
        }

        var used = default((long Bytes, long Overhead));
        using (var entry = BrokerTransaction.Enter(transaction, target.TransactionGroup, items.Length, now))
        {
            error = Pick(entry.Error, error);
            lock (target.SyncRoot)
            {
                error = Pick(target.CheckCanSend(), error);
                if (error.IsSuccess)
                {
                    // Again, because another send can have come first.
                    entry.Sends?.FindDuplicates(prepared, isDuplicate);
                    target.Duplicates?.Find(prepared, isDuplicate, now);
                    for (var i = 0; i < items.Length; i++)
                    {
                        sequenceNumbers[i] = IsScheduled(prepared[i], now) ? target.ReserveNumber() : 0;
                    }

                    target.RecordActivity(now);
                }
            }

            if (error.IsSuccess)
            {
                used = GetCharge(target, prepared, isDuplicate, now);
                var sends = entry.Sends ?? target.CreateSends();
                sends.Add(prepared, isDuplicate, sequenceNumbers, now);
                TakeReceived(prepared, isDuplicate);
                entry.Add(sends);
            }
        }

        if (reserved != used)
        {
            target.Size.Release(reserved.Bytes - used.Bytes, reserved.Overhead - used.Overhead);
        }

        RecordRefusal(target, error, refusal);

        return error;
    }

    /// <summary>
    /// Records an operation that failed because there was no room. The limit of a transaction has the same code as a full entity, so
    /// the code alone does not tell. Called without any broker lock.
    /// </summary>
    /// <param name="target">The queue or topic.</param>
    /// <param name="error">The result of the operation.</param>
    /// <param name="refusal">The result of the reservation.</param>
    public static void RecordRefusal(ITransactionTarget target, BrokerError error, BrokerError refusal)
    {
        if (!refusal.IsSuccess && error == refusal)
        {
            target.RecordRefusal(refusal.Code);
        }
    }

    /// <summary>Marks the messages whose ids an earlier message of the transaction has. Called under the lock of the transaction.</summary>
    public void FindDuplicates(ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate)
    {
        for (var i = 0; _ids is not null && i < items.Length; i++)
        {
            isDuplicate[i] |= items[i].Options.MessageId is { Length: > 0 } id && _ids.Contains(id);
        }
    }

    public sealed override void Include(TransactionCommit commit)
    {
        target.Include(commit);
        IncludeOthers(commit);
    }

    public sealed override BrokerError Check() => target.CheckCanSend();

    public sealed override void Apply(TransactionCommit commit)
    {
        target.Size.AddPending(-(ImmediateCharge.Bytes + ScheduledCharge.Bytes));
        if (_immediate.Count > 0)
        {
            StoreImmediate(commit);
        }

        if (_scheduled.Count > 0)
        {
            var isDuplicate = RememberIds(Scheduled, commit.Now);
            ReleaseDuplicates(Scheduled, isDuplicate, isScheduled: true);
            StoreScheduled(isDuplicate, commit);
        }
    }

    public sealed override void Undo(long now)
    {
        target.Size.AddPending(-(ImmediateCharge.Bytes + ScheduledCharge.Bytes));
        ReleaseImmediate();
        target.Size.Release(ScheduledCharge.Bytes, ScheduledCharge.Overhead + _idCharge);
    }

    /// <summary>Names the other entities that get messages.</summary>
    protected virtual void IncludeOthers(TransactionCommit commit)
    {
    }

    /// <summary>Stores <see cref="Immediate"/> and takes over what is reserved for it. Called under the locks of all entities.</summary>
    protected abstract void StoreImmediate(TransactionCommit commit);

    /// <summary>Stores <see cref="Scheduled"/>, except the duplicates. Called under the locks of all entities.</summary>
    protected abstract void StoreScheduled(ReadOnlySpan<bool> isDuplicate, TransactionCommit commit);

    /// <summary>Returns what is reserved for <see cref="Immediate"/>, because the transaction is rolled back.</summary>
    protected virtual void ReleaseImmediate() => target.Size.Release(ImmediateCharge.Bytes, ImmediateCharge.Overhead);

    /// <summary>
    /// Remembers the ids of messages, and returns which ones have become duplicates since they were sent. Called under the lock of the
    /// target.
    /// </summary>
    protected bool[] RememberIds(ReadOnlySpan<EnqueueItem> items, long now)
    {
        var isDuplicate = new bool[items.Length];
        target.Duplicates?.AddReserved(items, isDuplicate, now);

        return isDuplicate;
    }

    /// <summary>Returns what is reserved for messages that are not stored after all.</summary>
    protected void ReleaseDuplicates(ReadOnlySpan<EnqueueItem> items, ReadOnlySpan<bool> isDuplicate, bool isScheduled)
    {
        for (var i = 0; i < items.Length; i++)
        {
            if (isDuplicate[i])
            {
                target.Size.Release(target.GetSize(items[i].Message), target.GetOverhead(items[i], isScheduled));
            }
        }
    }

    private static BrokerError Pick(BrokerError first, BrokerError second) => first.IsSuccess ? second : first;

    private static bool IsScheduled(in EnqueueItem item, long now) => MessageEntity.IsInFuture(item.Options.ScheduledEnqueueTime, now);

    private static void FindKnown(
        ITransactionTarget target, ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, IBrokerTransaction transaction, long now)
    {
        if (target.Duplicates is not { } duplicates)
        {
            return;
        }

        BrokerTransaction.FindDuplicates(transaction, items, isDuplicate);
        lock (target.SyncRoot)
        {
            duplicates.Find(items, isDuplicate, now);
        }
    }

    /// <summary>
    /// Has the reservation of the transaction include the chunks that are counted since they arrived. The chunks of a duplicate stay
    /// with the receiver, which then lets go of them. Called before anybody can end the transaction.
    /// </summary>
    private static void TakeReceived(ReadOnlySpan<EnqueueItem> items, ReadOnlySpan<bool> isDuplicate)
    {
        for (var i = 0; i < items.Length; i++)
        {
            if (!isDuplicate[i])
            {
                items[i].Message.Chunks?.TakeReceived();
            }
        }
    }

    /// <summary>
    /// Returns what the messages and their ids take, except the chunks that are counted since they arrived. A duplicate takes nothing.
    /// </summary>
    private static (long Bytes, long Overhead) GetCharge(
        ITransactionTarget target, ReadOnlySpan<EnqueueItem> items, ReadOnlySpan<bool> isDuplicate, long now)
    {
        var bytes = 0L;
        var overhead = 0L;
        for (var i = 0; i < items.Length; i++)
        {
            if (!isDuplicate[i])
            {
                bytes += target.GetSize(items[i].Message);
                overhead += target.GetOverhead(items[i], IsScheduled(items[i], now)) + GetIdCharge(target, items[i])
                    - items[i].Message.ReceivedBytes;
            }
        }

        return (bytes, overhead);
    }

    private static long GetIdCharge(ITransactionTarget target, in EnqueueItem item) =>
        target.Duplicates is null ? 0 : DuplicateDetector.GetIdCharge(item.Options);

    private void Add(ReadOnlySpan<EnqueueItem> items, ReadOnlySpan<bool> isDuplicate, ReadOnlySpan<long> numbers, long now)
    {
        for (var i = 0; i < items.Length; i++)
        {
            if (isDuplicate[i])
            {
                continue;
            }

            ref readonly var item = ref items[i];
            var isScheduled = IsScheduled(item, now);
            var bytes = target.GetSize(item.Message);
            var overhead = target.GetOverhead(item, isScheduled);
            if (isScheduled)
            {
                _scheduled.Add(item);
                _numbers.Add(numbers[i]);
                ScheduledCharge = (ScheduledCharge.Bytes + bytes, ScheduledCharge.Overhead + overhead);
            }
            else
            {
                _immediate.Add(item);
                ImmediateCharge = (ImmediateCharge.Bytes + bytes, ImmediateCharge.Overhead + overhead);
            }

            target.Size.AddPending(bytes);
            _idCharge += GetIdCharge(target, item);
            if (target.Duplicates is not null && item.Options.MessageId is { Length: > 0 } id)
            {
                (_ids ??= new HashSet<string>(StringComparer.Ordinal)).Add(id);
            }
        }
    }
}

/// <summary>Messages that a transaction sends to another entity via its queue or topic.</summary>
internal sealed class PendingTransfer : TransactionOperation
{
    private readonly ITransactionTarget _via;
    private readonly string _destination;
    private readonly EnqueueItem[] _items;
    private readonly long _bytes;
    private readonly long _overhead;

    private PendingTransfer(ITransactionTarget via, string destination, EnqueueItem[] items, long bytes, long overhead)
    {
        _via = via;
        _destination = destination;
        _items = items;
        _bytes = bytes;
        _overhead = overhead;
    }

    /// <summary>Sends all messages via an entity, or none when it returns an error. Called without any broker lock.</summary>
    /// <param name="via">The queue or topic of the transaction.</param>
    /// <param name="forwarding">Finds the destination.</param>
    /// <param name="destination">The name of the queue or topic that gets the messages.</param>
    /// <param name="items">The messages, in order, with what the sender asked for. The destination acts on it.</param>
    /// <param name="transaction">The transaction.</param>
    /// <param name="now">The time in UTC ticks.</param>
    public static BrokerError Send(
        ITransactionTarget via, Forwarding forwarding, string destination, ReadOnlySpan<EnqueueItem> items,
        IBrokerTransaction transaction, long now)
    {
        var bytes = 0L;
        var overhead = 0L;
        var received = 0L;
        foreach (ref readonly var item in items)
        {
            ArgumentNullException.ThrowIfNull(item.Message, nameof(items));
            received += item.Message.ReceivedBytes;
            bytes += item.Message.Length;
            overhead += MemoryOverhead.GetTransfer(item.Options) + item.Message.GetChunkOverhead(withChunks: true);
        }

        var error = forwarding.HasDestination(destination) ? default : EntityErrors.NotFound(destination);
        var refusal = default(BrokerError);
        var isReserved = false;
        if (error.IsSuccess)
        {
            error = refusal = via.TryReserve(
                bytes, overhead - received, received > 0 ? ForwardingCredit.ForReceived(received) : null);
            isReserved = error.IsSuccess;
        }

        using (var entry = BrokerTransaction.Enter(transaction, via.TransactionGroup, items.Length, now))
        {
            error = entry.Error.IsSuccess ? error : entry.Error;
            lock (via.SyncRoot)
            {
                var stateError = via.CheckCanSend();
                error = stateError.IsSuccess ? error : stateError;
                if (error.IsSuccess)
                {
                    via.RecordActivity(now);
                }
            }

            if (error.IsSuccess)
            {
                via.Size.AddPending(bytes);
                foreach (ref readonly var item in items)
                {
                    // Before anybody can end the transaction. Its reservation includes the chunks from now on.
                    item.Message.Chunks?.TakeReceived();
                }

                entry.Add(new PendingTransfer(via, destination, items.ToArray(), bytes, overhead));
            }
        }

        if (isReserved && !error.IsSuccess)
        {
            via.Size.Release(bytes, overhead - received);
        }

        PendingSends.RecordRefusal(via, error, refusal);

        return error;
    }

    public override void Include(TransactionCommit commit) => _via.Include(commit);

    public override BrokerError Check() => _via.CheckCanSend();

    public override void Apply(TransactionCommit commit)
    {
        // The list counts the messages itself. Release after that, so that their bytes never stop counting.
        foreach (ref readonly var item in _items.AsSpan())
        {
            _via.AddTransfer(_destination, item.Message, item.Options);
        }

        _via.RecordActivity(commit.Now);
        Release();
    }

    public override void Undo(long now) => Release();

    private void Release()
    {
        _via.Size.AddPending(-_bytes);
        _via.Size.Release(_bytes, _overhead);
    }
}

/// <summary>Scheduled messages that a transaction cancels.</summary>
internal sealed class PendingCancel : TransactionOperation
{
    private readonly ITransactionTarget _target;

    // Each number once.
    private readonly long[] _numbers;

    private PendingCancel(ITransactionTarget target, long[] numbers)
    {
        _target = target;
        _numbers = numbers;
    }

    /// <summary>
    /// Cancels all of these messages when the transaction commits, or returns why one of them cannot be cancelled. Called without any
    /// broker lock.
    /// </summary>
    public static BrokerError Cancel(ITransactionTarget target, ReadOnlySpan<long> numbers, IBrokerTransaction transaction, long now)
    {
        var error = ScheduleTracker.CheckCancel(numbers);
        var distinct = new HashSet<long>();
        var refusal = default(BrokerError);
        using (var entry = BrokerTransaction.Enter(transaction, target.TransactionGroup, messages: 0, now))
        {
            error = entry.Error.IsSuccess ? error : entry.Error;
            lock (target.SyncRoot)
            {
                var stateError = target.CheckCanSend();
                error = stateError.IsSuccess ? error : stateError;
                for (var i = 0; error.IsSuccess && i < numbers.Length; i++)
                {
                    if (!target.IsScheduled(numbers[i]) || entry.IsCancelled(numbers[i]))
                    {
                        error = new BrokerError(BrokerErrorCode.MessageNotFound);
                    }

                    distinct.Add(numbers[i]);
                }
            }

            if (error.IsSuccess)
            {
                // The messages limit one transaction, but any number of transactions can cancel the same ones.
                error = refusal = target.Size.TryReserve(0, MemoryOverhead.GetPendingCancel(distinct.Count), limit: 0);
            }

            if (error.IsSuccess)
            {
                var cancelled = distinct.ToArray();
                entry.AddCancelled(cancelled);
                entry.Add(new PendingCancel(target, cancelled));
            }
        }

        PendingSends.RecordRefusal(target, error, refusal);

        return error;
    }

    public override void Include(TransactionCommit commit) => _target.Include(commit);

    public override BrokerError Check()
    {
        var error = _target.CheckCanSend();
        for (var i = 0; error.IsSuccess && i < _numbers.Length; i++)
        {
            if (!_target.IsScheduled(_numbers[i]))
            {
                error = new BrokerError(
                    BrokerErrorCode.MessageNotFound, "A scheduled message that it cancels has become active or was cancelled.");
            }
        }

        return error;
    }

    public override void Apply(TransactionCommit commit)
    {
        _target.RemoveScheduled(_numbers);
        Release();
    }

    // Until the commit, the messages stay as they are.
    public override void Undo(long now) => Release();

    private void Release() => _target.Size.Release(0, MemoryOverhead.GetPendingCancel(_numbers.Length));
}
