using Route127.Amqp.Server.Links;

namespace Route127.Amqp.Server;

/// <summary>
/// The flow state of one AMQP session (part 2, section 2.5.6). It counts transfer frames, not messages. All ids are serial
/// numbers that wrap around (RFC 1982), so they are only compared through their difference.
/// </summary>
/// <remarks>
/// The outbox reads and changes the outgoing side under its lock, so that a flow frame always agrees with the transfers
/// that are written before it. The read loop alone changes the incoming side.
/// </remarks>
internal sealed class SessionWindow
{
    /// <summary>The window that we announce, in both directions.</summary>
    public const uint Size = 65_536;

    /// <summary>The id of our first transfer frame.</summary>
    public const uint InitialOutgoingId = 1;

    /// <summary>
    /// The most deliveries to the client that can wait for its outcome. Neither credit nor the window limits them, because a
    /// client can renew both without settling anything.
    /// </summary>
    public const int MaxUnsettledDeliveries = 65_536;

    /// <summary>A <see cref="Parked"/> list up to this size is kept when it is empty.</summary>
    public const int KeptParked = 16;

    private readonly UnsettledTotal _total;
    private int _queuedUnsettled;
    private uint _nextIncomingId;
    private uint _framesReceived;
    private uint _framesAtLastFlow;

    /// <param name="channel">The channel of the session.</param>
    /// <param name="nextIncomingId">The id of the client's first transfer frame.</param>
    /// <param name="remoteIncomingWindow">The number of transfer frames that the client accepts.</param>
    /// <param name="total">The unsettled deliveries to the client in all sessions of the connection.</param>
    public SessionWindow(ushort channel, uint nextIncomingId, uint remoteIncomingWindow, UnsettledTotal total)
    {
        _total = total;
        Unsettled = new DeliveryTracker(total);
        Channel = channel;
        RemoteWindow = remoteIncomingWindow;
        _nextIncomingId = nextIncomingId;
    }

    public ushort Channel { get; }

    /// <summary>The id of our next transfer frame. Only for code that holds the outbox lock.</summary>
    public uint NextOutgoingId { get; internal set; } = InitialOutgoingId;

    /// <summary>The id of our next delivery, which all links of the session share. Only for code that holds the outbox lock.</summary>
    public uint NextDeliveryId { get; internal set; }

    /// <summary>The number of transfer frames that the client accepts now. Only for code that holds the outbox lock.</summary>
    public uint RemoteWindow { get; private set; }

    /// <summary>The deliveries of the session that wait in the outbox. Only for code that holds the outbox lock.</summary>
    public int QueuedDeliveries { get; set; }

    /// <summary>The part of <see cref="QueuedDeliveries"/> that is unsettled and has not started. Only for code that holds the outbox lock.</summary>
    public int QueuedUnsettled
    {
        get => _queuedUnsettled;
        set
        {
            var change = value - _queuedUnsettled;
            _queuedUnsettled = value;
            _total.Change(change);
        }
    }

    /// <summary>The deliveries that have started and that the client still has to settle. Only for code that holds the outbox lock.</summary>
    public DeliveryTracker Unsettled { get; }

    /// <summary>
    /// Whether no more unsettled deliveries are accepted, because of this session or of all sessions together. Only for code that
    /// holds the outbox lock.
    /// </summary>
    public bool IsUnsettledFull => QueuedUnsettled + Unsettled.Count >= MaxUnsettledDeliveries || _total.IsFullOrMustWait;

    /// <summary>
    /// The same for a delivery that has to wait if this is true. The outbox is then also woken when other connections make room.
    /// Only for code that holds the outbox lock.
    /// </summary>
    public bool MustWaitForUnsettled(ConnectionOutbox outbox)
    {
        if (!IsUnsettledFull)
        {
            return false;
        }

        // Once for each wait, because all connections share the lock of the list. This outbox is either still in the list, or
        // about to be woken.
        if (outbox.IsWaitingForOthers)
        {
            return true;
        }

        // Whatever the reason is, because it can be another one by the time that this session has room.
        // First the list, which can need memory. Whoever wakes this outbox needs its lock, so the order makes no other difference.
        _total.AddWaiting(outbox);
        outbox.IsWaitingForOthers = true;
        return IsUnsettledFull;
    }

    /// <summary>Whether the session has ended, so that nothing may be sent for it. Only for code that holds the outbox lock.</summary>
    public bool IsEnded { get; set; }

    /// <summary>The queues that wait for the window to open. Only for code that holds the outbox lock.</summary>
    public List<TransferQueue> Parked { get; } = [];

    /// <summary>
    /// Forgets the queue of a link that has ended, and gives memory back when few are left. Otherwise a client could open many
    /// links in one session after the other, and each session would keep a large list. Only for code that holds the outbox lock.
    /// </summary>
    public void Unpark(TransferQueue queue)
    {
        Parked.Remove(queue);
        if (Parked.Capacity > KeptParked && Parked.Count < Parked.Capacity / 4)
        {
            Parked.Capacity = Math.Max(2 * Parked.Count, KeptParked);
        }
    }

    /// <summary>The id that we expect on the client's next transfer frame.</summary>
    public uint NextIncomingId => Volatile.Read(ref _nextIncomingId);

    /// <summary>Whether half of the incoming window is used, so that the client needs a new flow frame.</summary>
    public bool NeedsFlow => unchecked(_framesReceived - Volatile.Read(ref _framesAtLastFlow)) >= Size / 2;

    /// <summary>Counts a transfer frame from the client.</summary>
    public void OnTransferReceived()
    {
        unchecked
        {
            Volatile.Write(ref _nextIncomingId, _nextIncomingId + 1);
            Volatile.Write(ref _framesReceived, _framesReceived + 1);
        }
    }

    /// <summary>Takes over the client's own count, which can differ from ours (part 2, section 2.5.6).</summary>
    public void SetNextIncomingId(uint clientNextOutgoingId) => Volatile.Write(ref _nextIncomingId, clientNextOutgoingId);

    /// <summary>Notes that a flow frame has restored the client's window. Only for code that holds the outbox lock.</summary>
    public void OnFlowSent() => Volatile.Write(ref _framesAtLastFlow, Volatile.Read(ref _framesReceived));

    /// <summary>Counts a transfer frame to the client. Only for code that holds the outbox lock.</summary>
    public void OnTransferSent()
    {
        RemoteWindow--;
        NextOutgoingId = unchecked(NextOutgoingId + 1);
    }

    /// <summary>Applies the window of a flow frame. Only for code that holds the outbox lock.</summary>
    /// <param name="clientNextIncomingId">The next id that the client expects, or null when it has not seen our begin.</param>
    /// <param name="clientIncomingWindow">The number of frames that the client accepts from that id.</param>
    public void UpdateRemoteWindow(uint? clientNextIncomingId, uint clientIncomingWindow)
    {
        // The frames that were on their way when the client sent the flow.
        var inFlight = unchecked(NextOutgoingId - (clientNextIncomingId ?? InitialOutgoingId));

        // A negative difference means that the client counted more frames than we sent.
        if (unchecked((int)inFlight) < 0)
        {
            inFlight = 0;
        }

        RemoteWindow = clientIncomingWindow > inFlight ? clientIncomingWindow - inFlight : 0;
    }
}
