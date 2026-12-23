using Route127.Memory;

namespace Route127.Amqp.Server.Links;

/// <summary>One link, from the client's attach to its detach. The derived types handle the messages of one direction.</summary>
/// <remarks>
/// The read loop makes all calls to the endpoint and owns the state, except for what other threads need for
/// <see cref="IAmqpLink"/>. That part is guarded by <see cref="ConnectionOutbox.Lock"/>, so no other lock is needed. A link
/// that sends nothing has an empty <see cref="TransferQueue"/>, so both directions end in the same way.
/// </remarks>
internal abstract class Link : TransferQueue, ILinkHandler, IAmqpLink
{
    private readonly AttachRequest _request;
    private readonly CancellationTokenSource _ended = new();

    // Guarded by the outbox lock.
    private bool _isDetachRequested;
    private AmqpErrorInfo? _detachError;

    protected Link(LinkRegistry registry, uint handle, AttachRequest request)
        : base(registry.Session.Window, handle)
    {
        Registry = registry;
        _request = request;
    }

    public string Name => _request.Name;

    public LinkDirection Direction => _request.Direction;

    /// <summary>The address in the client's attach. Null for a transaction coordinator.</summary>
    public string? Address => _request.Address;

    /// <summary>The deliveries of the link that are tracked. Only for <see cref="DeliveryTracker"/>.</summary>
    public int TrackedDeliveries { get; set; }

    protected LinkRegistry Registry { get; }

    protected AmqpSession Owner => Registry.Session;

    protected ConnectionOutbox Outbox => Registry.Session.Outbox;

    /// <summary>Whether the client has our reply. The read loop changes it under the outbox lock.</summary>
    protected bool IsAttached { get; private set; }

    /// <summary>Whether the endpoint has been released, or never will exist. Only for the read loop.</summary>
    protected bool IsReleased { get; private set; }

    /// <summary>Whether frames of the client have to be ignored until its detach arrives. Only for the read loop.</summary>
    protected bool IsIgnored => IsReleased || IsClosed;

    /// <summary>Asks the resolver for an endpoint. Called by the read loop.</summary>
    public void Start(ILinkEndpointResolver resolver)
    {
        // Before the call, because a result that nobody waits for would never be released.
        var attach = new PendingAttach(this);
        ValueTask<LinkAttachResult> pending;
        try
        {
            pending = resolver.AttachAsync(_request.CreateContext(Owner, this), _ended.Token);
        }
        catch (Exception exception)
        {
            OnResolved(result: null, exception);
            return;
        }

        if (pending.IsCompletedSuccessfully)
        {
            OnResolved(pending.Result, exception: null);
            return;
        }

        Owner.PendingAttaches++;
        try
        {
            attach.Wait(pending);
        }
        catch
        {
            // The read loop never hears of it, so the connection must not wait for it.
            Owner.PendingAttaches--;
            throw;
        }
    }

    /// <summary>Ends the link with an error. Called by the read loop, but not from inside a call to the endpoint.</summary>
    public void End(AmqpErrorInfo error)
    {
        if (IsReleased)
        {
            return;
        }

        if (!IsAttached)
        {
            Refuse(error);
            return;
        }

        lock (Outbox.Lock)
        {
            if (!IsClosed)
            {
                _detachError = error;
                Outbox.SendAfterTransfers(this, new TrailingFrame.Detach(error));
            }
        }

        LinkLog.Detached(this, Owner, error);
        Release();
    }

    public abstract void OnFlow(in AmqpFlow flow);

    public abstract void OnTransfer(in AmqpTransfer transfer, ReadOnlySpan<byte> payload);

    public void OnDetach(in AmqpDetach detach)
    {
        if (!IsAttached && !IsReleased)
        {
            // The client does not know our handle before it has an attach frame from us.
            Refuse(error: null);
            return;
        }

        // The endpoint is released before the answer. A client that has seen the answer can then use at once what the link
        // held, such as a session. If we have ended the link first, our detach can still wait behind transfers.
        Outbox.Discard(this);
        if (!IsReleased)
        {
            LinkLog.DetachedByClient(this, Owner);
        }

        Release();
        AmqpErrorInfo? error;
        lock (Outbox.Lock)
        {
            error = _detachError;
        }

        Outbox.SendDetach(this, error);
    }

    public void OnSessionEnded()
    {
        Registry.OnSessionEnded();
        Release();
    }

    public virtual bool TrySend(in LinkTransfer transfer) => false;

    public virtual void GrantCredit(uint credit)
    {
    }

    public virtual void CompleteDrain()
    {
    }

    public void Settle(uint deliveryId, in DeliveryOutcome outcome)
    {
        var hasFreedRoom = false;
        try
        {
            lock (Outbox.Lock)
            {
                var wasFull = Session.IsUnsettledFull;
                if (!IsClosed && Registry.GetDeliveries(Direction).Remove(deliveryId, this))
                {
                    Outbox.SendDisposition(Session, isReceiver: Direction == LinkDirection.Incoming, deliveryId, outcome);
                    hasFreedRoom = wasFull && !Session.IsUnsettledFull;
                }
            }
        }
        catch (OutOfMemoryException exception)
        {
            // Without the end of the session, the client would wait for the outcome for ever.
            Owner.OnOutOfMemory(exception);
            return;
        }

        if (hasFreedRoom)
        {
            Outbox.WakeRefused();
        }
    }

    public void Detach(AmqpErrorInfo? error)
    {
        try
        {
            RequestedDetach release;
            lock (Outbox.Lock)
            {
                if (IsClosed || _isDetachRequested)
                {
                    return;
                }

                // Before the first change, although a link without a reply does not need it. A failure then leaves nothing behind.
                AllocationFaults.BeforeAllocation();
                release = new RequestedDetach(this, error);
                _isDetachRequested = true;
                _detachError = error;
                if (!IsAttached)
                {
                    // The answer of the resolver is still on its way. It will be a refusal.
                    return;
                }

                Outbox.SendAfterTransfers(this, new TrailingFrame.Detach(error));
            }

            Owner.RunOnReadLoop(release);
        }
        catch (OutOfMemoryException exception)
        {
            // The end of the session ends the link too.
            Owner.OnOutOfMemory(exception);
        }
    }

    /// <summary>Takes over the endpoint of an accepted link. Throws when the result does not fit the link.</summary>
    protected abstract void SetEndpoint(LinkAttachResult result);

    /// <summary>Tells the endpoint, if there is one, that the link has ended.</summary>
    protected abstract void DetachEndpoint();

    /// <summary>Sends what has to follow our reply directly. Called under the outbox lock.</summary>
    protected virtual void OnReplySent()
    {
    }

    /// <summary>Tells the endpoint what has happened before our reply. Called without a lock.</summary>
    protected virtual void OnAttached()
    {
    }

    /// <summary>Ends the link because its endpoint has thrown an exception.</summary>
    protected void Fail(Exception exception)
    {
        Owner.OnHandlerFailed(exception);
        End(new AmqpErrorInfo(AmqpErrorConditions.InternalError, "The server failed to process the link."));
    }

    private void OnResolved(LinkAttachResult? result, Exception? exception)
    {
        if (IsReleased)
        {
            // The link has ended in the meantime. Cancelling the resolver is the normal way out.
            if (exception is not (null or OperationCanceledException))
            {
                Owner.OnHandlerFailed(exception);
            }

            DetachEndpoints(result);
            return;
        }

        if (exception is null)
        {
            if (result?.Refusal is { } refusal)
            {
                Refuse(refusal);
                return;
            }

            try
            {
                SetEndpoint(result ?? throw new InvalidOperationException("The resolver returned null."));
                Observer = result.Observer;
            }
            catch (Exception invalid)
            {
                DetachEndpoints(result);
                exception = invalid;
            }
        }

        if (exception is not null)
        {
            Owner.OnHandlerFailed(exception);
            Refuse(new AmqpErrorInfo(AmqpErrorConditions.InternalError, "The server failed to open the link."));
            return;
        }

        Open(result!);
    }

    private void Open(LinkAttachResult result)
    {
        AmqpErrorInfo? error;
        var isSent = false;
        lock (Outbox.Lock)
        {
            error = _detachError;
            if (!_isDetachRequested)
            {
                isSent = _request.TrySendReply(Owner, Handle, result);
                if (isSent)
                {
                    IsAttached = true;
                    Owner.Host.OnLinkOpened(Direction);
                    OnReplySent();
                }
            }
            else
            {
                isSent = true;
            }
        }

        if (!isSent)
        {
            // The session does not know the link yet when the resolver has answered at once.
            Release();
            EndSessionForFrameSize();
        }
        else if (IsAttached)
        {
            LinkLog.Attached(this, Owner);
            OnAttached();
        }
        else
        {
            Refuse(error);
        }
    }

    private void Refuse(AmqpErrorInfo? error)
    {
        LinkLog.Refused(this, Owner, error);
        if (_request.TrySendRefusal(Owner, Handle))
        {
            Outbox.SendDetach(this, error);
            Release();
        }
        else
        {
            Release();
            EndSessionForFrameSize();
        }
    }

    // Without an answer to the attach, the client could only wait.
    private void EndSessionForFrameSize() => Owner.End(new AmqpErrorInfo(
        AmqpErrorConditions.FrameSizeTooSmall, "The answer to the attach is larger than the client's maximum frame size."));

    /// <summary>Lets go of everything that the link holds. Called by the read loop, and does its work only once.</summary>
    private void Release()
    {
        if (IsReleased)
        {
            return;
        }

        IsReleased = true;
        if (IsAttached)
        {
            Owner.Host.OnLinkEnded(Direction);
        }

        // Each step is done also when there was no memory for the one before, because nobody tries again.
        try
        {
            // The callbacks belong to the resolver, so they must not run on the read loop.
            _ = _ended.CancelAsync();
        }
        finally
        {
            try
            {
                Registry.Remove(this);
            }
            finally
            {
                ReleaseEndpoint();
            }
        }
    }

    private void ReleaseEndpoint()
    {
        try
        {
            DetachEndpoint();
        }
        catch (Exception exception)
        {
            Owner.OnHandlerFailed(exception);
        }
    }

    /// <summary>Releases the endpoints of a result that is not used.</summary>
    private void DetachEndpoints(LinkAttachResult? result)
    {
        try
        {
            result?.Incoming?.OnDetached();
            result?.Outgoing?.OnDetached();
        }
        catch (Exception exception)
        {
            Owner.OnHandlerFailed(exception);
        }
    }

    /// <summary>
    /// Waits for the resolver and passes its answer to the read loop. The connection does not finish before that, so nothing here
    /// allocates once the resolver has been called. An async method would.
    /// </summary>
    private sealed class PendingAttach : ReadLoopWork
    {
        private readonly Link _link;
        private readonly Action _onAnswered;
        private ValueTask<LinkAttachResult> _pending;
        private LinkAttachResult? _result;
        private Exception? _failure;

        public PendingAttach(Link link)
            : base(link.Owner)
        {
            _link = link;
            _onAnswered = OnAnswered;
        }

        public void Wait(ValueTask<LinkAttachResult> pending)
        {
            _pending = pending;
            pending.ConfigureAwait(false).GetAwaiter().UnsafeOnCompleted(_onAnswered);
        }

        public override void Run()
        {
            Session.PendingAttaches--;
            _link.OnResolved(_result, _failure);
        }

        private void OnAnswered()
        {
            try
            {
                _result = _pending.GetAwaiter().GetResult();
            }
            catch (Exception exception)
            {
                _failure = exception;
            }

            _pending = default;
            Session.RunOnReadLoop(this);
        }
    }

    /// <summary>Releases a link that its endpoint has ended.</summary>
    private sealed class RequestedDetach(Link link, AmqpErrorInfo? error) : ReadLoopWork(link.Owner)
    {
        public override void Run()
        {
            // Not logged earlier, because the caller of Detach can hold a lock.
            if (!link.IsReleased)
            {
                LinkLog.Detached(link, Session, error);
            }

            link.Release();
        }
    }
}
