namespace Route127.Amqp.Server.Links;

/// <summary>A link on which the client receives. Keeps the credit of the client and passes its answers to the endpoint.</summary>
/// <remarks>
/// <see cref="TransferQueue.DeliveryCount"/> counts what has been written. <c>_deliveryCount</c> also counts what waits in the
/// outbox, because that has used its credit already.
/// </remarks>
internal sealed class OutgoingLink(LinkRegistry registry, uint handle, AttachRequest request) : Link(registry, handle, request)
{
    private readonly bool _sendsSettled = request.SendsSettled;
    private IOutgoingLink? _endpoint;

    // Guarded by the outbox lock.
    private uint _credit;
    private uint _deliveryCount;

    // What the client has asked for before our reply. Only for the read loop.
    private bool _hasEarlyFlow;
    private bool _isEarlyDrain;
    private bool _isEarlyEcho;

    public override void OnFlow(in AmqpFlow flow)
    {
        if (IsIgnored)
        {
            return;
        }

        if (flow.LinkCredit is { } linkCredit)
        {
            lock (Outbox.Lock)
            {
                // The deliveries that were on their way when the client sent the flow. A negative difference means that the
                // client counted more than we sent.
                var inFlight = unchecked(_deliveryCount - (flow.DeliveryCount ?? 0));
                if (unchecked((int)inFlight) < 0)
                {
                    inFlight = 0;
                }

                _credit = linkCredit > inFlight ? linkCredit - inFlight : 0;
            }
        }

        if (IsAttached)
        {
            PassFlow(flow.Drain, flow.Echo);
            return;
        }

        _hasEarlyFlow = true;
        _isEarlyDrain |= flow.Drain;
        _isEarlyEcho |= flow.Echo;
    }

    public override void OnTransfer(in AmqpTransfer transfer, ReadOnlySpan<byte> payload)
    {
        if (!IsIgnored)
        {
            End(new AmqpErrorInfo(AmqpErrorConditions.NotAllowed, "The client is the receiver of the link and cannot send on it."));
        }
    }

    /// <summary>Passes an outcome of the client to the endpoint. Called by the read loop.</summary>
    public void OnDisposition(uint deliveryId, ReadOnlySpan<byte> deliveryTag, in DeliveryOutcome outcome)
    {
        if (IsIgnored)
        {
            Registry.OnSettlementLost(outcome);
            return;
        }

        try
        {
            _endpoint!.OnDisposition(deliveryId, deliveryTag, outcome);
        }
        catch (Exception exception)
        {
            Registry.OnSettlementLost(outcome);
            Fail(exception);
        }
    }

    public override bool TrySend(in LinkTransfer transfer)
    {
        try
        {
            return TryQueue(transfer);
        }
        catch (OutOfMemoryException exception)
        {
            // Nothing was queued, so the broker keeps the message. Nothing would ask it for the message again, so the session ends.
            Owner.OnOutOfMemory(exception);
            return false;
        }
    }

    private bool TryQueue(in LinkTransfer transfer)
    {
        lock (Outbox.Lock)
        {
            if (!IsAttached || _credit == 0)
            {
                return false;
            }

            var isAccepted = _sendsSettled && !transfer.Settled
                ? Outbox.TryEnqueue(this, new LinkTransfer
                {
                    DeliveryTag = transfer.DeliveryTag,
                    MessageFormat = transfer.MessageFormat,
                    Settled = true,
                    CountsWhileQueued = transfer.CountsWhileQueued,
                    Prefix = transfer.Prefix,
                    Payload = transfer.Payload,
                    Rest = transfer.Rest,
                    RestLength = transfer.RestLength,
                    MessageCount = transfer.MessageCount,
                })
                : Outbox.TryEnqueue(this, transfer);
            if (isAccepted)
            {
                _credit--;
                _deliveryCount = unchecked(_deliveryCount + 1);
            }

            return isAccepted;
        }
    }

    public override void CompleteDrain()
    {
        try
        {
            lock (Outbox.Lock)
            {
                if (!IsAttached || IsClosed)
                {
                    return;
                }

                _deliveryCount = unchecked(_deliveryCount + _credit);
                _credit = 0;
                Outbox.SendAfterTransfers(this, new TrailingFrame.Flow(new LinkFlow(Handle, _deliveryCount, LinkCredit: 0, Drain: true)));
            }
        }
        catch (OutOfMemoryException exception)
        {
            Owner.OnOutOfMemory(exception);
        }
    }

    protected internal override void OnDeliveryStarted(uint deliveryId, ReadOnlySpan<byte> deliveryTag, bool settled)
    {
        // A link that we have closed still sends what it has accepted, but it no longer takes an answer.
        if (settled)
        {
            return;
        }

        var deliveries = Registry.GetDeliveries(LinkDirection.Outgoing);
        if (IsClosed)
        {
            deliveries.NoteLost(deliveryId);
        }
        else
        {
            deliveries.Add(deliveryId, this, deliveryTag);
        }
    }

    protected internal override void OnWritable()
    {
        if (IsIgnored)
        {
            return;
        }

        try
        {
            _endpoint!.OnWritable();
        }
        catch (Exception exception)
        {
            Fail(exception);
        }
    }

    protected override void SetEndpoint(LinkAttachResult result)
    {
        if (result.Outgoing is null || result.Incoming is not null)
        {
            throw new InvalidOperationException("The resolver returned an invalid result for an outgoing link.");
        }

        _endpoint = result.Outgoing;
    }

    protected override void OnAttached()
    {
        if (_hasEarlyFlow)
        {
            PassFlow(_isEarlyDrain, _isEarlyEcho);
        }
    }

    protected override void DetachEndpoint()
    {
        var endpoint = _endpoint;
        _endpoint = null;
        endpoint?.OnDetached();
    }

    private void PassFlow(bool drain, bool echo)
    {
        uint credit;
        lock (Outbox.Lock)
        {
            credit = _credit;
        }

        try
        {
            _endpoint!.OnFlow(credit, drain);
        }
        catch (Exception exception)
        {
            Fail(exception);
            return;
        }

        // The answer to a drain request also has the state of the link.
        if (echo && !drain)
        {
            SendState();
        }
    }

    /// <summary>Tells the client the state of the link at this point of the output, before the deliveries that still wait.</summary>
    private void SendState()
    {
        lock (Outbox.Lock)
        {
            if (!IsClosed)
            {
                var credit = (ulong)_credit + unchecked(_deliveryCount - DeliveryCount);
                Outbox.SendFlow(Session, new LinkFlow(Handle, DeliveryCount, (uint)Math.Min(credit, uint.MaxValue), Drain: false));
            }
        }
    }
}
