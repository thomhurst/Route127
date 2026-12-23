using System.Buffers;

namespace Route127.Amqp.Server.Links;

/// <summary>The links of one AMQP session and their unsettled deliveries.</summary>
/// <remarks>The read loop calls everything, except for the members that need the outbox lock.</remarks>
internal sealed class LinkRegistry(AmqpSession session, ILinkEndpointResolver resolver) : ISessionHandler
{
    /// <summary>
    /// The most deliveries of a client that can wait for an outcome in one session. The credit of a link does not limit them,
    /// because clients can ignore it.
    /// </summary>
    public const int MaxUnsettledIncoming = 65_536;

    // The attached links. A Java client uses one name for both links of a pair, so the direction belongs to the key.
    private readonly Dictionary<(string Name, LinkDirection Direction), Link> _links = [];
    private readonly DeliveryTracker _incoming = new(session.Memory.UnsettledIncoming);

    public AmqpSession Session { get; } = session;

    /// <summary>The number of links for which there is memory. For tests.</summary>
    internal int LinkCapacity => _links.Capacity;

    /// <summary>The unsettled deliveries of one direction. Only for code that holds the outbox lock.</summary>
    public DeliveryTracker GetDeliveries(LinkDirection direction) =>
        direction == LinkDirection.Incoming ? _incoming : Session.Window.Unsettled;

    public ILinkHandler OnAttach(in AmqpAttach attach)
    {
        var request = new AttachRequest(attach);
        var key = (request.Name, request.Direction);
        if (_links.TryGetValue(key, out var earlier))
        {
            // The new link takes over (part 2, section 2.6.1). An SDK needs this when its first link hangs.
            earlier.End(new AmqpErrorInfo(AmqpErrorConditions.Stolen, "The client has attached another link with the same name."));
        }

        // We use the client's handle as ours too. It is free on both sides at the same time.
        Link link = request.Direction == LinkDirection.Incoming
            ? new IncomingLink(this, attach.Handle, request)
            : new OutgoingLink(this, attach.Handle, request);
        if (!Session.IsEnded)
        {
            try
            {
                _links[key] = link;
                link.Start(resolver);
            }
            catch
            {
                // The session never gets the link, so it cannot tell it. The endpoint can exist already.
                link.OnSessionEnded();
                throw;
            }
        }

        return link;
    }

    public void OnDisposition(in AmqpDisposition disposition)
    {
        var outcome = OutcomeCodec.Decode(disposition.State, out var isFinal);
        if (!disposition.Settled && !isFinal)
        {
            return;
        }

        if (disposition.Settled && disposition.IsReceiver)
        {
            outcome = outcome with { IsSettled = true };
        }

        var first = disposition.First;
        var distance = unchecked((disposition.Last ?? first) - first);
        var isInTransaction = disposition.IsReceiver && !outcome.TransactionId.IsEmpty;
        bool isLost;
        var deliveries = GetDeliveries(disposition.IsReceiver ? LinkDirection.Outgoing : LinkDirection.Incoming);
        int count;
        ArraySegment<uint> found = default;
        lock (Session.Outbox.Lock)
        {
            count = deliveries.Count;
            isLost = isInTransaction && deliveries.IsAnyLost(first, distance);
            if (distance >= (uint)count && count > 0)
            {
                found = deliveries.FindRange(first, distance);
            }
        }

        if (isLost)
        {
            OnSettlementLost(outcome);
        }

        if (count == 0)
        {
            return;
        }

        if (found.Array is null)
        {
            for (var offset = 0u; offset <= distance; offset++)
            {
                OnDisposition(deliveries, unchecked(first + offset), disposition, outcome);
            }

            return;
        }

        try
        {
            found.AsSpan().Sort();
            foreach (var offset in found)
            {
                OnDisposition(deliveries, unchecked(first + offset), disposition, outcome);
            }
        }
        finally
        {
            ArrayPool<uint>.Shared.Return(found.Array);
        }
    }

    public void OnDispositionAfterEnd(in AmqpDisposition disposition)
    {
        if (!disposition.IsReceiver)
        {
            return;
        }

        var outcome = OutcomeCodec.Decode(disposition.State, out _);
        if (outcome.TransactionId.IsEmpty)
        {
            return;
        }

        bool isLost;
        lock (Session.Outbox.Lock)
        {
            isLost = Session.Window.Unsettled.IsAnyLost(
                disposition.First, unchecked((disposition.Last ?? disposition.First) - disposition.First));
        }

        if (isLost)
        {
            OnSettlementLost(outcome);
        }
    }

    /// <summary>
    /// Tells the resolver that no endpoint handles an outcome of the client, if it belongs to a transaction. Without a transaction,
    /// the message is only delivered again. Called by the read loop, without a lock.
    /// </summary>
    public void OnSettlementLost(in DeliveryOutcome outcome)
    {
        if (!outcome.TransactionId.IsEmpty)
        {
            resolver.OnSettlementLost(Session.Connection, outcome.TransactionId);
        }
    }

    /// <summary>
    /// Remembers a delivery of the client until it is settled. Returns false when the session or the connection has too many.
    /// </summary>
    public bool TryTrackIncoming(uint deliveryId, IncomingLink link)
    {
        lock (Session.Outbox.Lock)
        {
            if (_incoming.Count >= MaxUnsettledIncoming || Session.Memory.UnsettledIncoming.IsFull)
            {
                return false;
            }

            _incoming.Add(deliveryId, link, tag: default);
            return true;
        }
    }

    /// <summary>Forgets a link and its deliveries. The locks of its messages belong to the broker and stay.</summary>
    public void Remove(Link link)
    {
        var key = (link.Name, link.Direction);
        if (_links.TryGetValue(key, out var current) && current == link)
        {
            _links.Remove(key);
            LinkTable.Shrink(_links);
        }

        bool wasFull;
        lock (Session.Outbox.Lock)
        {
            wasFull = Session.Window.IsUnsettledFull;
            GetDeliveries(link.Direction).RemoveAll(link);
        }

        if (wasFull)
        {
            Session.Outbox.WakeRefused();
        }
    }

    /// <summary>Forgets all deliveries at once, which is faster than doing it for each link.</summary>
    public void OnSessionEnded()
    {
        bool wasFull;
        lock (Session.Outbox.Lock)
        {
            wasFull = Session.Window.IsUnsettledFull;
            _incoming.Clear();
            Session.Window.Unsettled.Clear();
        }

        if (wasFull)
        {
            // Another session can have waited for the limit of the connection.
            Session.Outbox.WakeRefused();
        }
    }

    private void OnDisposition(DeliveryTracker deliveries, uint deliveryId, in AmqpDisposition disposition, in DeliveryOutcome outcome)
    {
        TrackedDelivery delivery;
        lock (Session.Outbox.Lock)
        {
            // A client can repeat an outcome while the endpoint has not settled the delivery. Only the first one counts.
            if (!deliveries.TryTakeOutcome(deliveryId, disposition.Settled, out delivery))
            {
                return;
            }
        }

        // The state that a client gives its own message has no meaning for us.
        if (delivery.Link is OutgoingLink link)
        {
            link.OnDisposition(deliveryId, delivery.Tag, outcome);
        }
    }
}
