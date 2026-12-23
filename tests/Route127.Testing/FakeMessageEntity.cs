using Route127.Azure.Broker;

namespace Route127.Testing;

/// <summary>A message passed to <see cref="IMessageEntity.Enqueue"/> or <see cref="IMessageEntity.EnqueueBatch"/>.</summary>
public sealed record RecordedEnqueue(EncodedMessage Message, SendOptions Options, long SequenceNumber, IBrokerTransaction? Transaction);

/// <summary>A message passed to <see cref="IMessageEntity.EnqueueTransfer"/> or <see cref="IMessageEntity.EnqueueTransferBatch"/>.</summary>
public sealed record RecordedEnqueueTransfer(
    string DestinationPath, EncodedMessage Message, SendOptions Options, long SequenceNumber, IBrokerTransaction Transaction);

/// <summary>A call to <see cref="IMessageEntity.CancelScheduled"/>.</summary>
public sealed record RecordedCancellation(IReadOnlyList<long> SequenceNumbers, IBrokerTransaction? Transaction);

/// <summary>A call to <see cref="IMessageEntity.Settle"/>.</summary>
public sealed record RecordedMessageSettlement(Guid LockToken, Settlement Settlement, IBrokerTransaction? Transaction);

/// <summary>A call to <see cref="IMessageEntity.Peek"/>.</summary>
public sealed record RecordedPeek(long FromSequenceNumber, string? SessionId, int MaxCount);

/// <summary>A call to <see cref="IMessageEntity.ReceiveBySequenceNumber"/>.</summary>
public sealed record RecordedReceive(IReadOnlyList<long> SequenceNumbers, ReceiveMode Mode, string? SessionId);

/// <summary>A call to <see cref="IMessageEntity.DeleteMessages"/>.</summary>
public sealed record RecordedDeletion(int MaxCount, DateTimeOffset EnqueuedBefore, string? SessionId);

/// <summary>
/// An entity that returns scripted results and records the calls that succeed. It stores nothing: a message that is sent is not
/// delivered. Use <see cref="FakeConsumer.Deliver"/> to deliver one.
/// </summary>
public sealed class FakeMessageEntity(string path, EntityKind kind = EntityKind.Queue, ISessionManager? sessions = null) : IMessageEntity
{
    private readonly Recording<RecordedEnqueue> _enqueued = new();
    private readonly Recording<RecordedEnqueueTransfer> _enqueuedTransfers = new();
    private readonly Recording<RecordedCancellation> _cancellations = new();
    private readonly Recording<FakeConsumer> _consumers = new();
    private readonly Recording<RecordedMessageSettlement> _settlements = new();
    private readonly Recording<Guid> _renewals = new();
    private readonly Recording<RecordedPeek> _peeks = new();
    private readonly Recording<RecordedReceive> _receives = new();
    private readonly Recording<RecordedDeletion> _deletions = new();
    private long _lastSequenceNumber;

    public string Path { get; } = path;

    public EntityKind Kind { get; } = kind;

    /// <summary>By default the part of the path before a subscription or subqueue.</summary>
    public string TransactionPath { get; } = path.Split(["/Subscriptions/", "/$"], 2, StringSplitOptions.None)[0];

    public ISessionManager? Sessions { get; } = sessions;

    /// <summary>When set to a failure, every operation that can fail returns it and has no effect.</summary>
    public BrokerError Error { get; set; }

    /// <summary>What <see cref="GetSendLimit"/> returns.</summary>
    public long SendLimit { get; set; } = 256 * 1024;

    /// <summary>What <see cref="RenewLock"/> returns.</summary>
    public DateTimeOffset LockedUntil { get; set; }

    /// <summary>Tokens for which <see cref="Settle"/> and <see cref="RenewLock"/> report a lost lock.</summary>
    public IReadOnlyCollection<Guid> LostLocks { get; set; } = [];

    /// <summary>
    /// What <see cref="Peek"/> and <see cref="ReceiveBySequenceNumber"/> return. A peek returns them up to the size of the
    /// destination and leaves out those before its first number. A receive returns the requested ones, whatever their state, and
    /// fails when one is missing or requested twice. It does not remove or lock them.
    /// </summary>
    public IReadOnlyList<OutgoingDelivery> StoredMessages { get; set; } = [];

    /// <summary>What <see cref="DeleteMessages"/> returns, up to its largest number.</summary>
    public int DeletableMessages { get; set; }

    public IReadOnlyList<RecordedEnqueue> Enqueued => _enqueued.ToSnapshot();

    public IReadOnlyList<RecordedEnqueueTransfer> EnqueuedTransfers => _enqueuedTransfers.ToSnapshot();

    public IReadOnlyList<RecordedCancellation> Cancellations => _cancellations.ToSnapshot();

    public IReadOnlyList<FakeConsumer> Consumers => _consumers.ToSnapshot();

    public IReadOnlyList<RecordedMessageSettlement> Settlements => _settlements.ToSnapshot();

    public IReadOnlyList<Guid> Renewals => _renewals.ToSnapshot();

    public IReadOnlyList<RecordedPeek> Peeks => _peeks.ToSnapshot();

    public IReadOnlyList<RecordedReceive> Receives => _receives.ToSnapshot();

    public IReadOnlyList<RecordedDeletion> Deletions => _deletions.ToSnapshot();

    public BrokerResult<long> GetSendLimit() => new(Error, Error.IsSuccess ? SendLimit : 0);

    public SendResult Enqueue(EncodedMessage message, in SendOptions options, IBrokerTransaction? transaction = null)
    {
        if (!Error.IsSuccess)
        {
            return new SendResult(Error, 0);
        }

        var sequenceNumber = Interlocked.Increment(ref _lastSequenceNumber);
        _enqueued.Add(new RecordedEnqueue(message, options, sequenceNumber, transaction));

        return new SendResult(default, sequenceNumber);
    }

    public BrokerError EnqueueBatch(ReadOnlySpan<EnqueueItem> items, Span<long> sequenceNumbers, IBrokerTransaction? transaction = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(sequenceNumbers.Length, items.Length);
        if (!Error.IsSuccess)
        {
            return Error;
        }

        for (var i = 0; i < items.Length; i++)
        {
            sequenceNumbers[i] = Interlocked.Increment(ref _lastSequenceNumber);
            _enqueued.Add(new RecordedEnqueue(items[i].Message, items[i].Options, sequenceNumbers[i], transaction));
        }

        return default;
    }

    public BrokerError CancelScheduled(ReadOnlySpan<long> sequenceNumbers, IBrokerTransaction? transaction = null)
    {
        if (Error.IsSuccess)
        {
            _cancellations.Add(new RecordedCancellation(sequenceNumbers.ToArray(), transaction));
        }

        return Error;
    }

    public SendResult EnqueueTransfer(string destinationPath, EncodedMessage message, in SendOptions options, IBrokerTransaction transaction)
    {
        if (!Error.IsSuccess)
        {
            return new SendResult(Error, 0);
        }

        var sequenceNumber = Interlocked.Increment(ref _lastSequenceNumber);
        _enqueuedTransfers.Add(new RecordedEnqueueTransfer(destinationPath, message, options, sequenceNumber, transaction));

        return new SendResult(default, sequenceNumber);
    }

    public BrokerError EnqueueTransferBatch(string destinationPath, ReadOnlySpan<EnqueueItem> items, IBrokerTransaction transaction)
    {
        foreach (ref readonly var item in items)
        {
            var error = EnqueueTransfer(destinationPath, item.Message, item.Options, transaction).Error;
            if (!error.IsSuccess)
            {
                return error;
            }
        }

        return default;
    }

    public BrokerResult<IConsumer> AddConsumer(IDeliverySink sink, in ConsumerOptions options)
    {
        if (!Error.IsSuccess)
        {
            return new BrokerResult<IConsumer>(Error, null);
        }

        var consumer = new FakeConsumer(sink, options);
        _consumers.Add(consumer);

        return new BrokerResult<IConsumer>(default, consumer);
    }

    public BrokerError Settle(Guid lockToken, in Settlement settlement, IBrokerTransaction? transaction = null)
    {
        if (Error.IsSuccess && LostLocks.Contains(lockToken))
        {
            return new BrokerError(BrokerErrorCode.MessageLockLost);
        }

        if (Error.IsSuccess)
        {
            _settlements.Add(new RecordedMessageSettlement(lockToken, settlement, transaction));
        }

        return Error;
    }

    public BrokerResult<DateTimeOffset> RenewLock(Guid lockToken)
    {
        if (!Error.IsSuccess)
        {
            return new BrokerResult<DateTimeOffset>(Error, default);
        }

        if (LostLocks.Contains(lockToken))
        {
            return new BrokerResult<DateTimeOffset>(new BrokerError(BrokerErrorCode.MessageLockLost), default);
        }

        _renewals.Add(lockToken);

        return new BrokerResult<DateTimeOffset>(default, LockedUntil);
    }

    public BrokerResult<int> Peek(long fromSequenceNumber, string? sessionId, Span<OutgoingDelivery> destination)
    {
        if (!Error.IsSuccess)
        {
            return new BrokerResult<int>(Error, 0);
        }

        _peeks.Add(new RecordedPeek(fromSequenceNumber, sessionId, destination.Length));

        return new BrokerResult<int>(default, CopyStoredMessages(destination, fromSequenceNumber));
    }

    public BrokerResult<int> ReceiveBySequenceNumber(
        ReadOnlySpan<long> sequenceNumbers, ReceiveMode mode, string? sessionId, Span<OutgoingDelivery> destination)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(destination.Length, sequenceNumbers.Length);
        if (!Error.IsSuccess)
        {
            return new BrokerResult<int>(Error, 0);
        }

        if (sequenceNumbers.IsEmpty)
        {
            return new BrokerResult<int>(new BrokerError(BrokerErrorCode.InvalidArgument), 0);
        }

        var remaining = StoredMessages.ToDictionary(message => message.SequenceNumber);
        var found = new OutgoingDelivery[sequenceNumbers.Length];
        for (var i = 0; i < found.Length; i++)
        {
            if (!remaining.Remove(sequenceNumbers[i], out found[i]))
            {
                return new BrokerResult<int>(new BrokerError(BrokerErrorCode.MessageNotFound), 0);
            }
        }

        found.CopyTo(destination);
        _receives.Add(new RecordedReceive(sequenceNumbers.ToArray(), mode, sessionId));

        return new BrokerResult<int>(default, found.Length);
    }

    public BrokerResult<int> DeleteMessages(int maxCount, DateTimeOffset enqueuedBefore, string? sessionId)
    {
        if (!Error.IsSuccess)
        {
            return new BrokerResult<int>(Error, 0);
        }

        _deletions.Add(new RecordedDeletion(maxCount, enqueuedBefore, sessionId));

        return new BrokerResult<int>(default, Math.Min(maxCount, DeletableMessages));
    }

    private int CopyStoredMessages(Span<OutgoingDelivery> destination, long fromSequenceNumber)
    {
        var count = 0;
        foreach (var message in StoredMessages.Where(message => message.SequenceNumber >= fromSequenceNumber).Take(destination.Length))
        {
            destination[count++] = message;
        }

        return count;
    }
}
