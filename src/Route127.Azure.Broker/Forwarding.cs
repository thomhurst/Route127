using Microsoft.Extensions.Logging;

namespace Route127.Azure.Broker;

/// <summary>Delivers forwarded messages to their destinations. One for each broker, shared by every <see cref="Forwarder"/>.</summary>
internal sealed class Forwarding
{
    /// <summary>The most times that a message can be forwarded.</summary>
    /// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-auto-forwarding</remarks>
    public const int MaxHops = 4;

    /// <summary>The reason for a message that was forwarded too often.</summary>
    /// <remarks>This and the description: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-dead-letter-queues</remarks>
    public const string MaxHopsExceeded = "MaxTransferHopCountExceeded";

    /// <summary>The description for a message that was forwarded too often.</summary>
    public const string MaxHopsExceededDescription =
        "The maximum number of allowed hops when forwarding between queues exceeded the limit. This value is set to 4.";

    private readonly EntityRegistry _registry;
    private readonly IMessagePropertyReaderFactory _readers;
    private readonly IMessageRewriter _rewriter;
    private readonly BrokerClocks _clocks;
    private readonly Action<IThreadPoolWorkItem> _queue;

    /// <summary>Creates what the forwarders of a broker share.</summary>
    /// <param name="registry">Finds the destinations.</param>
    /// <param name="readers">Reads the values of a message that its destination acts on.</param>
    /// <param name="rewriter">Adds the reason to a message that could not be forwarded.</param>
    /// <param name="clocks">The clocks of the broker.</param>
    /// <param name="memory">The memory budget of the broker. Wakes the forwarders that wait for it.</param>
    /// <param name="logger">Gets the events of the forwarders. Must not throw.</param>
    /// <param name="queue">Runs a forwarder later, never on the calling thread. Null for the thread pool. Tests pass their own.</param>
    public Forwarding(
        EntityRegistry registry, IMessagePropertyReaderFactory readers, IMessageRewriter rewriter, BrokerClocks clocks, MemoryBudget memory,
        ILogger logger, Action<IThreadPoolWorkItem>? queue = null)
    {
        _registry = registry;
        _readers = readers;
        _rewriter = rewriter;
        _clocks = clocks;
        _queue = queue ?? (static item => ThreadPool.UnsafeQueueUserWorkItem(item, preferLocal: false));
        Memory = memory;
        Logger = logger;
        TimerRetries = new TimerRetries(clocks.Connection, logger);
        MemoryWaiters = new MemoryWaiters(TryQueue);
        memory.RoomReturned = MemoryWaiters.OnRoomReturned;
    }

    /// <summary>The clock for the time between two attempts.</summary>
    public TimeProvider RetryClock => _clocks.Connection;

    /// <summary>The memory budget of the broker.</summary>
    public MemoryBudget Memory { get; }

    /// <summary>Gets the events of the forwarders. Must not throw.</summary>
    public ILogger Logger { get; }

    /// <summary>Creates timers later that had no memory. For every timer of the broker, not only those of the forwarders.</summary>
    public TimerRetries TimerRetries { get; }

    /// <summary>The forwarders that wait for memory.</summary>
    public MemoryWaiters MemoryWaiters { get; }

    /// <summary>
    /// Lets a work item run on another thread. Returns false when there was no memory for that. Can be called under an entity lock,
    /// because it only adds to a queue.
    /// </summary>
    public bool TryQueue(IThreadPoolWorkItem item)
    {
        try
        {
            _queue(item);

            return true;
        }
        catch (OutOfMemoryException)
        {
            return false;
        }
    }

    /// <summary>The time of the broker clock in UTC ticks. Never called under a lock.</summary>
    public long GetNow() => _clocks.Broker.GetUtcNow().UtcTicks;

    /// <summary>
    /// Sends a message to its destination, as a client would. The error is <see cref="BrokerErrorCode.ServerBusy"/> when it can
    /// succeed later, so not for a message that needs more than the whole memory budget. For every other one,
    /// <paramref name="failure"/> says what becomes of the message. Called without a lock.
    /// </summary>
    /// <exception cref="OutOfMemoryException">Nothing was sent yet, so it can succeed later.</exception>
    /// <param name="transfer">The message.</param>
    /// <param name="source">The path of the entity that the message leaves, for the log.</param>
    /// <param name="failure">Why the message could not be delivered.</param>
    public BrokerError Deliver(in ClaimedMessage transfer, string source, out TransferFailure failure)
    {
        failure = default;
        if (transfer.Values.HopCount >= MaxHops)
        {
            failure = new TransferFailure(MaxHopsExceeded, MaxHopsExceededDescription, IsUndeliverable: true);

            return new BrokerError(BrokerErrorCode.NotAllowed, MaxHopsExceededDescription);
        }

        BrokerError error;
        var isSending = false;
        var isPartlySent = false;
        try
        {
            var hop = transfer.Values.HopCount + 1;
            var values = transfer.Values with
            {
                HopCount = (byte)hop,
                Credit = transfer.Values.Credit is { } credit ? credit with { Hop = hop } : null,
            };
            var options = transfer.Options ?? ReadOptions(transfer.Message);
            isSending = true;
            error = Send(transfer.Destination, transfer.Message, options, values, out var isSessionMissing);
            if (isSessionMissing)
            {
                failure = new TransferFailure(DeadLettering.SessionIdIsNull, DeadLettering.SessionIdIsNullDescription, IsUndeliverable: true);

                return error;
            }
        }
        catch (Exception exception) when (isSending || exception is not OutOfMemoryException)
        {
            // A defect, for example of a rule. This runs on the thread pool, where an exception would end the process. Without memory,
            // some subscriptions can have their copy already, so this does not try again.
            BrokerLog.ForwardingThrew(Logger, exception, transfer.Number, source, transfer.Destination);
            error = new BrokerError(BrokerErrorCode.InternalError, exception.Message);
            isPartlySent = isSending;
        }

        if (!error.IsSuccess)
        {
            failure = new TransferFailure(error.Code.ToString(), error.Detail, IsUndeliverable: false, isPartlySent);
        }

        return error;
    }

    /// <summary>Whether a queue or topic with this name exists. Called without a lock.</summary>
    public bool HasDestination(string name) => _registry.TryGet<IMessageEntity>(name, out _);

    /// <summary>Adds the reason of a failure to a message. Called without a lock.</summary>
    public EncodedMessage AddReason(EncodedMessage message, in TransferFailure failure, ReasonLog log) =>
        DeadLettering.AddReason(message, failure.Reason, failure.Description, _rewriter, log);

    private BrokerError Send(
        string destination, EncodedMessage message, in SendOptions options, in ForwardedValues values, out bool isSessionMissing)
    {
        isSessionMissing = false;
        if (!_registry.TryGet<IMessageEntity>(destination, out var entity))
        {
            return EntityErrors.NotFound(destination);
        }

        // Clients cannot send such a message, because the limit of their link stops it.
        var limit = entity.GetSendLimit();
        if (limit.IsSuccess && message.Length > limit.Value)
        {
            return new BrokerError(
                BrokerErrorCode.MessageSizeExceeded,
                $"The message has {message.Length} bytes, but '{entity.Path}' accepts at most {limit.Value}.");
        }

        // A topic accepts a message without a session, and each subscription then decides about its copy.
        isSessionMissing = limit.IsSuccess && entity.Sessions is not null && options.SessionId is null;

        return entity switch
        {
            MessageEntity queue => queue.EnqueueForwarded(message, options, values),
            TopicEntity topic => topic.EnqueueForwarded(message, options, values),
            _ => throw new InvalidOperationException($"The entity '{entity.Path}' cannot receive forwarded messages."),
        };
    }

    /// <summary>
    /// Reads what the destination acts on. A scheduled time has passed, so it no longer counts. The time-to-live starts again, as for
    /// a new send. That is unconfirmed: see docs/compatibility.md.
    /// </summary>
    private SendOptions ReadOptions(EncodedMessage message)
    {
        var properties = _readers.Create(message);

        return new SendOptions
        {
            MessageId = Read("MessageId"),
            SessionId = Read("SessionId"),
            PartitionKey = Read("PartitionKey"),
            TimeToLive = SubscriptionCopies.ReadTimeToLive(properties),
        };

        string? Read(string name) => properties.TryGetSystem(name, out var value) ? value.Reference as string : null;
    }
}
