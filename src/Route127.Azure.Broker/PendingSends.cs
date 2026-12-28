using System.Runtime.InteropServices;
using Route127.Memory;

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

    /// <summary>The messages that go to another entity. Called under the lock.</summary>
    TransferList Transfers { get; }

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
    private List<EnqueueItem>? _immediate;
    private List<EnqueueItem>? _scheduled;
    private List<long>? _numbers;
    private HashSet<string>? _ids;

    // What the remembered ids will take. The detector takes it over, or releases it.
    private long _idCharge;

    // What Store did, for Apply and Unstore.
    private long _idPosition;
    private bool[] _immediateDuplicates = [];
    private bool[] _scheduledDuplicates = [];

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
    /// broker lock. Changes nothing when there is no memory.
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
        try
        {
            using var entry = BrokerTransaction.Enter(transaction, target.TransactionGroup, items.Length, now);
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
                // Everything that needs memory comes before the first change.
                var sends = entry.Sends ?? target.CreateSends();
                sends.Reserve(prepared, now);
                entry.Reserve();
                used = GetCharge(target, prepared, isDuplicate, now);
                sends.Add(prepared, isDuplicate, sequenceNumbers, now);
                TakeReceived(prepared, isDuplicate);
                entry.Add(sends);
            }
        }
        catch (OutOfMemoryException)
        {
            target.Size.Release(reserved.Bytes, reserved.Overhead);
            throw;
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

    public sealed override void Store(TransactionCommit commit)
    {
        _idPosition = target.Duplicates?.NextPosition ?? 0;
        try
        {
            _immediateDuplicates = RememberIds(Immediate, commit.Now);
            _scheduledDuplicates = RememberIds(Scheduled, commit.Now);
            StoreMessages(_immediateDuplicates, _scheduledDuplicates, commit);
        }
        catch
        {
            target.Duplicates?.Undo(_idPosition, isReserved: true);
            throw;
        }
    }

    public sealed override void Unstore(TransactionCommit commit)
    {
        RemoveMessages(_immediateDuplicates, _scheduledDuplicates);
        target.Duplicates?.Undo(_idPosition, isReserved: true);
    }

    public sealed override void Apply(TransactionCommit commit)
    {
        target.Size.AddPending(-(ImmediateCharge.Bytes + ScheduledCharge.Bytes));
        ReleaseIds(Immediate, _immediateDuplicates);
        ReleaseIds(Scheduled, _scheduledDuplicates);
        ReleaseDuplicates(Scheduled, _scheduledDuplicates, isScheduled: true);
        if (Immediate.Length > 0 || Scheduled.Length > 0)
        {
            ApplyMessages(_immediateDuplicates, commit);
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

    /// <summary>
    /// Stores <see cref="Immediate"/> and <see cref="Scheduled"/>, except the duplicates, or changes nothing when it throws. The messages
    /// take over what is reserved for them. Called under the locks of all entities.
    /// </summary>
    protected abstract void StoreMessages(
        ReadOnlySpan<bool> isImmediateDuplicate, ReadOnlySpan<bool> isScheduledDuplicate, TransactionCommit commit);

    /// <summary>
    /// Undoes <see cref="StoreMessages"/>. What is reserved for the messages belongs to this operation again. Needs no memory. Called under
    /// the same hold of the locks.
    /// </summary>
    protected abstract void RemoveMessages(ReadOnlySpan<bool> isImmediateDuplicate, ReadOnlySpan<bool> isScheduledDuplicate);

    /// <summary>
    /// Finishes <see cref="StoreMessages"/>, and returns what is reserved for the duplicates in <see cref="Immediate"/>. Needs no memory.
    /// Called under the locks of all entities.
    /// </summary>
    protected abstract void ApplyMessages(ReadOnlySpan<bool> isImmediateDuplicate, TransactionCommit commit);

    /// <summary>Returns what is reserved for <see cref="Immediate"/>, because the transaction is rolled back.</summary>
    protected virtual void ReleaseImmediate() => target.Size.Release(ImmediateCharge.Bytes, ImmediateCharge.Overhead);

    /// <summary>
    /// Remembers the ids of messages, and returns which ones have become duplicates since they were sent. Called under the lock of the
    /// target.
    /// </summary>
    private bool[] RememberIds(ReadOnlySpan<EnqueueItem> items, long now)
    {
        if (items.IsEmpty)
        {
            return [];
        }

        AllocationFaults.BeforeAllocation();
        var isDuplicate = new bool[items.Length];
        target.Duplicates?.Add(items, isDuplicate, now, credit: null, isReserved: true, out _);

        return isDuplicate;
    }

    /// <summary>Returns what is reserved for the ids of duplicates.</summary>
    private void ReleaseIds(ReadOnlySpan<EnqueueItem> items, ReadOnlySpan<bool> isDuplicate)
    {
        for (var i = 0; i < items.Length; i++)
        {
            if (isDuplicate[i])
            {
                target.Size.Memory.Release(DuplicateDetector.GetIdCharge(items[i].Options));
            }
        }
    }

    /// <summary>
    /// Counts messages once more that were stored. Removing them again then leaves what is reserved for them.
    /// </summary>
    protected void CountAgain(ReadOnlySpan<EnqueueItem> items, ReadOnlySpan<bool> isDuplicate, bool isScheduled)
    {
        for (var i = 0; i < items.Length; i++)
        {
            if (!isDuplicate[i])
            {
                target.Size.Add(items[i].Message.Length, target.GetOverhead(items[i], isScheduled));
            }
        }
    }

    /// <summary>Returns what is reserved for messages that are not stored after all.</summary>
    protected void ReleaseDuplicates(ReadOnlySpan<EnqueueItem> items, ReadOnlySpan<bool> isDuplicate, bool isScheduled)
    {
        for (var i = 0; i < items.Length; i++)
        {
            if (isDuplicate[i])
            {
                target.Size.Release(items[i].Message.Length, target.GetOverhead(items[i], isScheduled));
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
                bytes += items[i].Message.Length;
                overhead += target.GetOverhead(items[i], IsScheduled(items[i], now)) + GetIdCharge(target, items[i])
                    - items[i].Message.ReceivedBytes;
            }
        }

        return (bytes, overhead);
    }

    private static long GetIdCharge(ITransactionTarget target, in EnqueueItem item) =>
        target.Duplicates is null ? 0 : DuplicateDetector.GetIdCharge(item.Options);

    /// <summary>Gets the memory for more messages, so that <see cref="Add"/> cannot fail.</summary>
    private void Reserve(ReadOnlySpan<EnqueueItem> items, long now)
    {
        var scheduledCount = 0;
        foreach (ref readonly var item in items)
        {
            scheduledCount += IsScheduled(item, now) ? 1 : 0;
        }

        if (scheduledCount < items.Length)
        {
            Room.Ensure(ref _immediate, items.Length - scheduledCount);
        }

        if (scheduledCount > 0)
        {
            Room.Ensure(ref _scheduled, scheduledCount);
            Room.Ensure(ref _numbers, scheduledCount);
        }

        if (target.Duplicates is not null)
        {
            Room.Ensure(_ids ??= new HashSet<string>(StringComparer.Ordinal), items.Length);
        }
    }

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
            var bytes = item.Message.Length;
            var overhead = target.GetOverhead(item, isScheduled);
            if (isScheduled)
            {
                _scheduled!.Add(item);
                _numbers!.Add(numbers[i]);
                ScheduledCharge = (ScheduledCharge.Bytes + bytes, ScheduledCharge.Overhead + overhead);
            }
            else
            {
                _immediate!.Add(item);
                ImmediateCharge = (ImmediateCharge.Bytes + bytes, ImmediateCharge.Overhead + overhead);
            }

            target.Size.AddPending(bytes);
            _idCharge += GetIdCharge(target, item);
            if (target.Duplicates is not null && item.Options.MessageId is { Length: > 0 } id)
            {
                _ids!.Add(id);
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

    /// <summary>
    /// Sends all messages via an entity, or none when it returns an error or when there is no memory. Called without any broker lock.
    /// </summary>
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

        try
        {
            using var entry = BrokerTransaction.Enter(transaction, via.TransactionGroup, items.Length, now);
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
                // Everything that needs memory comes before the first change.
                var operation = new PendingTransfer(via, destination, items.ToArray(), bytes, overhead);
                entry.Reserve();
                via.Size.AddPending(bytes);
                foreach (ref readonly var item in items)
                {
                    // Before anybody can end the transaction. Its reservation includes the chunks from now on.
                    item.Message.Chunks?.TakeReceived();
                }

                entry.Add(operation);
            }
        }
        catch (OutOfMemoryException) when (isReserved)
        {
            via.Size.Release(bytes, overhead - received);
            throw;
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

    public override void Store(TransactionCommit commit) => _via.Transfers.Reserve(_items.Length);

    public override void Unstore(TransactionCommit commit) => _via.Transfers.EndReservation(_items.Length);

    public override void Apply(TransactionCommit commit)
    {
        _via.Transfers.EndReservation(_items.Length);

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
    /// broker lock. Changes nothing when there is no memory.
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
                // Everything that needs memory comes before the first change.
                var cancelled = distinct.ToArray();
                var operation = new PendingCancel(target, cancelled);
                entry.ReserveCancelled(cancelled.Length);
                entry.Reserve();

                // The messages limit one transaction, but any number of transactions can cancel the same ones.
                error = refusal = target.Size.TryReserve(0, MemoryOverhead.GetPendingCancel(cancelled.Length), limit: 0);
                if (error.IsSuccess)
                {
                    entry.AddCancelled(cancelled);
                    entry.Add(operation);
                }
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
