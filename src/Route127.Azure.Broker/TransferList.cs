namespace Route127.Azure.Broker;

/// <summary>
/// Messages that go to another entity "via" this one. They are never messages of this entity, so nobody can receive or peek them.
/// </summary>
/// <remarks>
/// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-transactions#transfers-and-send-via. Transactions
/// fill it when they commit.
/// </remarks>
/// <param name="size">Counts the messages.</param>
/// <param name="forwarding">Delivers the messages.</param>
/// <param name="sourceLock">The lock of the entity.</param>
/// <param name="sourcePath">The path of the entity, for the log.</param>
/// <param name="reasonLog">Learns why the reason of a failure could not be added.</param>
/// <param name="getFailedTransfers">
/// Returns the subqueue for messages that could not be delivered, or null when the entity was deleted.
/// </param>
internal sealed class TransferList(
    EntitySize size, Forwarding forwarding, Lock sourceLock, string sourcePath, ReasonLog reasonLog, Func<MessageEntity?> getFailedTransfers)
    : Forwarder(forwarding, sourceLock, sourcePath, reasonLog)
{
    private readonly Lock _lock = sourceLock;

    // The first one stays until it has been delivered.
    private readonly Queue<ClaimedMessage> _transfers = new();
    private long _bytes;

    // For how many messages a commit has got the memory without adding them yet.
    private int _reserved;

    /// <summary>The number of messages that were not delivered yet, and their encoded size. Read under the lock of the entity.</summary>
    public (long Count, long Bytes) Waiting => (_transfers.Count, _bytes);

    /// <summary>
    /// Gets the memory for more messages, besides those of earlier calls, so that <see cref="Add"/> cannot fail. Followed by
    /// <see cref="EndReservation"/> under the same hold of the lock.
    /// </summary>
    public void Reserve(int count)
    {
        Room.Ensure(_transfers, _reserved + count);
        _reserved += count;
    }

    /// <summary>Ends <see cref="Reserve"/>, just before the messages are added or because they are not.</summary>
    public void EndReservation(int count) => _reserved -= count;

    /// <summary>
    /// Adds a message and has it delivered soon. Changes nothing when there is no memory for it. It counts whatever the limits are, because
    /// the transaction has reserved room for it and gives that back afterwards. Called under the lock of the entity.
    /// </summary>
    public void Add(string destination, EncodedMessage message, in SendOptions options)
    {
        Room.Ensure(_transfers);
        var overhead = MemoryOverhead.GetTransfer(options);
        size.Add(message.Length, overhead + message.GetChunkOverhead(withChunks: false));

        // The transaction gives back what it has reserved for them.
        message.HoldChunks(size.Memory, isReserved: false);
        var values = default(ForwardedValues) with { Credit = new ForwardingCredit(message.Bytes.Length + overhead) };
        _transfers.Enqueue(new ClaimedMessage(0, message, destination, values, options));
        _bytes += message.Length;
        Wake();
    }

    /// <summary>Forgets every message, because the entity is deleted. Called under its lock, and followed by <see cref="Forwarder.UpdateTimer"/>.</summary>
    public void Clear()
    {
        foreach (var transfer in _transfers)
        {
            Release(transfer);
        }

        _transfers.Clear();
        Room.Trim(_transfers);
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
            _bytes -= removed.Message.Length;
            Release(removed);
        }
    }

    private void Release(in ClaimedMessage transfer)
    {
        var overhead = MemoryOverhead.GetTransfer(transfer.Options.GetValueOrDefault());
        size.Release(transfer.Message.Length, overhead + transfer.Message.GetChunkOverhead(withChunks: false));
        transfer.Message.ReleaseChunks(size.Memory);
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
