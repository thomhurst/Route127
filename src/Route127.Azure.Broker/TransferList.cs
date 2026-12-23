namespace Route127.Azure.Broker;

/// <summary>
/// Messages that go to another entity "via" this one. They are never messages of this entity, so nobody can receive or peek them.
/// </summary>
/// <remarks>
/// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-transactions#transfers-and-send-via. Transactions
/// fill it: https://github.com/thomhurst/Route127/issues/34. That issue also reserves room for the messages.
/// </remarks>
/// <param name="forwarding">Delivers the messages.</param>
/// <param name="sourceLock">The lock of the entity.</param>
/// <param name="sourcePath">The path of the entity, for the log.</param>
/// <param name="reasonLog">Learns why the reason of a failure could not be added.</param>
/// <param name="getFailedTransfers">
/// Returns the subqueue for messages that could not be delivered, or null when the entity was deleted.
/// </param>
internal sealed class TransferList(
    Forwarding forwarding, Lock sourceLock, string sourcePath, ReasonLog reasonLog, Func<MessageEntity?> getFailedTransfers)
    : Forwarder(forwarding, sourceLock, sourcePath, reasonLog)
{
    private readonly Lock _lock = sourceLock;

    // The first one stays until it has been delivered.
    private readonly Queue<ClaimedMessage> _transfers = new();
    private long _bytes;

    /// <summary>The number of messages that were not delivered yet, and their encoded size. Read under the lock of the entity.</summary>
    public (long Count, long Bytes) Waiting => (_transfers.Count, _bytes);

    /// <summary>Adds a message and has it delivered soon. Called under the lock of the entity.</summary>
    public void Add(string destination, EncodedMessage message, in SendOptions options)
    {
        _transfers.Enqueue(new ClaimedMessage(0, message, destination, default, options));
        _bytes += message.Bytes.Length;
        Wake();
    }

    /// <summary>Forgets every message, because the entity is deleted. Called under its lock, and followed by <see cref="Forwarder.UpdateTimer"/>.</summary>
    public void Clear()
    {
        _transfers.Clear();
        _transfers.TrimExcess();
        _bytes = 0;
        Stop();
    }

    // The time-to-live starts at the destination.
    protected override bool CanExpire => false;

    protected override bool TryClaim(long now, out ClaimedMessage transfer) => _transfers.TryPeek(out transfer);

    protected override void Remove(in ClaimedMessage transfer)
    {
        if (_transfers.TryDequeue(out var removed))
        {
            _bytes -= removed.Message.Bytes.Length;
        }
    }

    // It never left its place, so the list is empty only when the entity was deleted.
    protected override bool Return(in ClaimedMessage transfer, long now) => _transfers.Count > 0;

    // Nobody can receive or lock these messages.
    protected override void UpdateSourceTimers() => UpdateTimer();

    protected override bool Fail(in ClaimedMessage transfer, EncodedMessage message, bool isUndeliverable)
    {
        var target = getFailedTransfers();
        var now = Forwarding.GetNow();
        var isMoved = false;
        lock (_lock)
        {
            // Under both locks, so that the message is always counted once.
            if (target is not null && _transfers.Count > 0)
            {
                target.AddFailedTransfer(message, transfer.Values, now);
                Remove(transfer);
                isMoved = true;
            }
        }

        target?.UpdateTimers();

        return isMoved;
    }
}
