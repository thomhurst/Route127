using System.Buffers;
using Route127.Buffers;

namespace Route127.Amqp.Server.Links;

/// <summary>A link on which the client sends. Collects the frames of each delivery and keeps the client supplied with credit.</summary>
internal sealed class IncomingLink(LinkRegistry registry, uint handle, AttachRequest request) : Link(registry, handle, request)
{
    /// <summary>
    /// What a partly received message costs besides its content: the smallest array of a <see cref="FrameBuffer"/>, and roughly
    /// the object with the tag.
    /// </summary>
    public const int PartialOverhead = 512 + 128;

    /// <summary>The most bytes in the id of a transaction, from section 4.5.4 of part 4 of AMQP 1.0. Longer ones are not refused here.</summary>
    public const int MaxTransactionIdLength = 32;

    private IIncomingLink? _endpoint;
    private int _maxMessageSize;

    // The largest message that the endpoint gets in one block.
    private int _maxBlockSize;
    private bool _ignoresMemoryBudget;

    // The delivery that has started and is not complete. There is at most one. Its content moves from the buffer to chunks when it has
    // more than one chunk, on a link that accepts large messages.
    private readonly FrameBuffer _content = new();
    private ChunkBuffer? _chunks;
    private Delivery? _partial;

    // What is counted for it, and the part of that for its content. Once the message is larger than a block, it has other limits.
    private long _charge;
    private long _contentCharge;
    private LargeMessage? _large;

    // The deliveries that have started, which is the client's delivery count. Written by the read loop.
    private uint _deliveryCount = request.InitialDeliveryCount;

    // The credit that a flow frame restores. Guarded by the outbox lock.
    private uint _credit;

    // The delivery count of the last flow frame. Written under the outbox lock.
    private uint _countAtLastFlow;

    private enum Problem : byte
    {
        None,

        /// <summary>The message is larger than the link accepts.</summary>
        TooLarge,

        /// <summary>The client has sent it before it had our reply, and so without any credit.</summary>
        NotAttached,

        /// <summary>It did not fit into the memory budget while it arrived.</summary>
        BudgetUsed,

        /// <summary>The connection has too many partly received messages, or all connections have too many large ones.</summary>
        ConnectionFull,

        /// <summary>It needs more than the whole memory budget.</summary>
        NeverFits,
    }

    /// <summary>Whether half of the credit is used. The client can also have used more than all of it.</summary>
    private bool NeedsCredit
    {
        get
        {
            var credit = Volatile.Read(ref _credit);
            return credit > 0 && unchecked(_deliveryCount - Volatile.Read(ref _countAtLastFlow)) >= credit - (credit / 2);
        }
    }

    public override void OnFlow(in AmqpFlow flow)
    {
        if (flow.DeliveryCount is { } deliveryCount)
        {
            Volatile.Write(ref _deliveryCount, deliveryCount);
        }

        // Before our reply there is no answer to an echo request. The first flow frame then gives it.
        if (IsAttached && !IsIgnored && (flow.Echo || NeedsCredit))
        {
            SendCredit();
        }
    }

    public override void OnTransfer(in AmqpTransfer transfer, ReadOnlySpan<byte> payload)
    {
        if (IsIgnored)
        {
            return;
        }

        // Credit is not checked: the Python SDK sends up to 10,000 messages without asking for it.
        if (_partial is null)
        {
            Volatile.Write(ref _deliveryCount, unchecked(_deliveryCount + 1));
            OnFirstFrame(transfer, payload);
        }
        else
        {
            OnNextFrame(_partial, transfer, payload);
        }

        if (IsAttached && !IsIgnored && NeedsCredit)
        {
            SendCredit();
        }
    }

    public override void GrantCredit(uint credit)
    {
        try
        {
            lock (Outbox.Lock)
            {
                if (IsClosed)
                {
                    return;
                }

                Volatile.Write(ref _credit, credit > uint.MaxValue - _credit ? uint.MaxValue : _credit + credit);
                if (IsAttached)
                {
                    SendCredit();
                }
            }
        }
        catch (OutOfMemoryException exception)
        {
            Owner.OnOutOfMemory(exception);
        }
    }

    protected internal override void OnWritable()
    {
    }

    protected override void SetEndpoint(LinkAttachResult result)
    {
        if (result.Incoming is null || result.Outgoing is not null || result.MaxMessageSize is 0 or > int.MaxValue
            || result.MaxBlockSize is < LinkAttachResult.SmallestMaxBlockSize or > LinkAttachResult.LargestMaxBlockSize)
        {
            throw new InvalidOperationException("The resolver returned an invalid result for an incoming link.");
        }

        _endpoint = result.Incoming;
        _maxMessageSize = (int)result.MaxMessageSize;
        _maxBlockSize = result.MaxBlockSize;
        _ignoresMemoryBudget = result.IgnoresMemoryBudget;
    }

    protected override void OnReplySent()
    {
        if (_credit > 0)
        {
            SendCredit();
        }
    }

    protected override void DetachEndpoint()
    {
        DropPartial();
        var endpoint = _endpoint;
        _endpoint = null;
        endpoint?.OnDetached();
    }

    private static ReadOnlySpan<byte> GetTransactionId(in AmqpTransfer transfer) =>
        !transfer.State.IsEmpty && AmqpDescriptor.Peek(transfer.State).Code == AmqpDescriptor.TransactionalState
            ? OutcomeCodec.DecodeTransactionId(transfer.State)
            : default;

    private void OnFirstFrame(in AmqpTransfer transfer, ReadOnlySpan<byte> payload)
    {
        if (transfer.Aborted)
        {
            return;
        }

        if (transfer.DeliveryId is not { } deliveryId || !transfer.DeliveryTag.HasValue)
        {
            End(new AmqpErrorInfo(AmqpErrorConditions.InvalidField, "The first transfer of a delivery needs an id and a tag."));
            return;
        }

        if (transfer.DeliveryTag.Value.Length > ConnectionOutbox.MaxTagLength)
        {
            End(new AmqpErrorInfo(AmqpErrorConditions.InvalidField, "The delivery tag has more than 32 bytes."));
            return;
        }

        if (transfer.More)
        {
            _partial = new Delivery(deliveryId, transfer.DeliveryTag.Value.ToArray(), transfer.MessageFormat ?? 0);
            Collect(_partial, transfer, payload, PartialOverhead);
            return;
        }

        // The usual case. The endpoint reads the message from the buffer of the transport.
        Complete(
            new IncomingDelivery
            {
                DeliveryId = deliveryId,
                MessageFormat = transfer.MessageFormat ?? 0,
                Settled = transfer.Settled ?? false,
                DeliveryTag = transfer.DeliveryTag.Value,
                TransactionId = GetTransactionId(transfer),
                Payload = payload,
            },
            FindProblem(payload.Length));
    }

    private void OnNextFrame(Delivery partial, in AmqpTransfer transfer, ReadOnlySpan<byte> payload)
    {
        if ((transfer.DeliveryId is { } id && id != partial.Id)
            || (transfer.DeliveryTag.HasValue && !transfer.DeliveryTag.Value.SequenceEqual(partial.Tag))
            || (transfer.MessageFormat is { } format && format != partial.MessageFormat))
        {
            End(new AmqpErrorInfo(AmqpErrorConditions.NotAllowed, "The previous delivery of the link is not complete."));
            return;
        }

        if (transfer.Aborted)
        {
            DropPartial();
            return;
        }

        Collect(partial, transfer, payload, overhead: 0);
        if (transfer.More)
        {
            return;
        }

        _partial = null;
        if (partial.Problem != Problem.None)
        {
            Complete(CreateDelivery(partial, payload: default), GetFinalProblem(partial));
        }
        else if (_large is null)
        {
            CompleteBlock(partial);
        }
        else
        {
            CompleteLarge(partial, _large);
        }
    }

    private static IncomingDelivery CreateDelivery(Delivery partial, ReadOnlySpan<byte> payload, ReceivedChunks? chunks = null) => new()
    {
        DeliveryId = partial.Id,
        MessageFormat = partial.MessageFormat,
        Settled = partial.IsSettled,
        DeliveryTag = partial.Tag,
        TransactionId = partial.TransactionId,
        Payload = payload,
        Chunks = chunks,
    };

    private void CompleteBlock(Delivery partial)
    {
        var content = _content.Take();
        if (_chunks is { } chunks)
        {
            // It could have become a large message, but it has at most the size of a block.
            var length = (int)partial.Length;
            content = new ArraySegment<byte>(ContentAllocator.TryTwice(length, ArrayPool<byte>.Shared.Rent), 0, length);
            chunks.ToSequence().CopyTo(content);
            _chunks = null;
        }

        // Before the endpoint reserves room for the whole message. Otherwise it would have to fit into the budget twice.
        ReleaseCharge();
        try
        {
            Complete(CreateDelivery(partial, content), Problem.None);
        }
        finally
        {
            Return(content);
        }
    }

    private void CompleteLarge(Delivery partial, LargeMessage large)
    {
        // The budget counts the message without a gap: until the endpoint takes that over, or until it has refused the message.
        var charge = _charge;
        var received = new ReceivedChunks(_chunks!.ToSequence(), charge);
        _chunks = null;
        _large = null;
        _charge = _contentCharge = 0;
        Owner.Memory.EndLarge(large, isReleased: false);
        try
        {
            Complete(CreateDelivery(partial, payload: default, received), Problem.None);
        }
        finally
        {
            if (!received.IsTakenOver)
            {
                Owner.Memory.ReleaseEnded(charge);
            }
        }
    }

    private void Collect(Delivery partial, in AmqpTransfer transfer, ReadOnlySpan<byte> payload, int overhead)
    {
        partial.IsSettled |= transfer.Settled ?? false;
        partial.Length += payload.Length;
        var transactionId = GetTransactionId(transfer);
        if (partial.Problem != Problem.None)
        {
            // Nothing more is kept for it. Its length still tells whether it could ever fit.
            return;
        }

        // Every frame can repeat the id of the transaction.
        var isNewTransactionId = !transactionId.IsEmpty && !transactionId.SequenceEqual(partial.TransactionId);
        partial.Problem = FindProblem(partial.Length);
        if (partial.Problem == Problem.None)
        {
            var contentCharge = GetContentCharge(partial.Length);
            partial.Problem = Charge(
                partial.Length, overhead + contentCharge - _contentCharge + (isNewTransactionId ? transactionId.Length : 0));
            _contentCharge = contentCharge;
        }

        if (partial.Problem != Problem.None)
        {
            partial.TransactionId = [];
            DropContent();
            return;
        }

        if (isNewTransactionId)
        {
            partial.TransactionId = transactionId.ToArray();
        }

        if (_chunks is null && UsesChunks(partial.Length))
        {
            _chunks = new ChunkBuffer();
            var start = _content.Take();
            _chunks.Append(start);
            Return(start);
        }

        if (_chunks is null)
        {
            _content.AppendBytes(payload);
        }
        else
        {
            _chunks.Append(payload);
        }
    }

    /// <summary>
    /// Whether a content of this length is in chunks. Only on a link that accepts large messages, because the others would only copy
    /// their messages once more.
    /// </summary>
    private bool UsesChunks(long length) => length > ChunkBuffer.ChunkSize && _maxMessageSize > _maxBlockSize;

    private long GetContentCharge(long length) => UsesChunks(length) ? ChunkBuffer.GetCharge(length) : length;

    /// <summary>Counts bytes for a message that then has a number of bytes.</summary>
    private Problem Charge(long length, long bytes)
    {
        if (length > _maxBlockSize && _large is null)
        {
            _large = Owner.Memory.StartLarge(_charge);
        }

        MemoryLimit? limit;
        if (_large is null)
        {
            limit = Owner.Memory.AddPartial(bytes, _ignoresMemoryBudget);
        }
        else
        {
            limit = Owner.Memory.AddLarge(_large, bytes);
            if (limit is not null)
            {
                // That has given back what was counted.
                _large = null;
                _charge = 0;
            }
        }

        switch (limit)
        {
            case MemoryLimit.Budget:
                return Problem.BudgetUsed;
            case MemoryLimit.Connection:
                return Problem.ConnectionFull;
            default:
                _charge += bytes;
                return Problem.None;
        }
    }

    private void ReleaseCharge()
    {
        if (_large is not null)
        {
            Owner.Memory.EndLarge(_large, isReleased: true);
        }
        else if (_charge > 0)
        {
            Owner.Memory.ReleasePartial(_charge);
        }

        _large = null;
        _charge = _contentCharge = 0;
    }

    /// <summary>
    /// Returns the problem of a message whose length is now known. When it was dropped because of others, but could not fit without them
    /// either, the client must not try again.
    /// </summary>
    private Problem GetFinalProblem(Delivery partial)
    {
        if (partial.Problem is not (Problem.BudgetUsed or Problem.ConnectionFull))
        {
            return partial.Problem;
        }

        if (partial.Length > _maxMessageSize)
        {
            return Problem.TooLarge;
        }

        // A small request does not need room in the budget.
        var needsBudget = !_ignoresMemoryBudget || partial.Length > _maxBlockSize;
        return needsBudget && PartialOverhead + GetContentCharge(partial.Length) > Owner.Memory.BudgetInBytes
            ? Problem.NeverFits
            : partial.Problem;
    }

    private Problem FindProblem(long length)
    {
        if (!IsAttached)
        {
            return Problem.NotAttached;
        }

        return length > _maxMessageSize ? Problem.TooLarge : Problem.None;
    }

    private void Complete(in IncomingDelivery delivery, Problem problem)
    {
        if (problem != Problem.None)
        {
            Refuse(delivery, problem);
            return;
        }

        if (!delivery.Settled && !Registry.TryTrackIncoming(delivery.DeliveryId, this))
        {
            End(new AmqpErrorInfo(AmqpErrorConditions.ResourceLimitExceeded, "The session or the connection has too many unsettled deliveries."));
            return;
        }

        try
        {
            _endpoint!.OnMessage(delivery);
        }
        catch (Exception exception)
        {
            Fail(exception);
        }
    }

    private void Refuse(in IncomingDelivery delivery, Problem problem)
    {
        MemoryLimit? limit = problem switch
        {
            Problem.BudgetUsed => MemoryLimit.Budget,
            Problem.ConnectionFull => MemoryLimit.Connection,
            Problem.NeverFits => MemoryLimit.WholeBudget,
            _ => null,
        };
        if (limit is { } passed)
        {
            RefuseForMemory(delivery, passed);
            return;
        }

        if (problem == Problem.TooLarge)
        {
            Observer?.OnRefused(MessageRefusal.TooLarge);
        }

        LinkLog.DeliveryRefused(Owner, Handle, delivery.DeliveryId, problem == Problem.TooLarge ? "It is too large." : "The link is not attached yet.");
        if (delivery.Settled)
        {
            return;
        }

        Outbox.SendDisposition(Session, isReceiver: true, delivery.DeliveryId, problem == Problem.TooLarge
            ? new DeliveryOutcome
            {
                Kind = OutcomeKind.Rejected,
                Error = new AmqpErrorInfo(AmqpErrorConditions.MessageSizeExceeded, "The message is larger than the link accepts."),
            }
            : new DeliveryOutcome { Kind = OutcomeKind.Released });
    }

    private void RefuseForMemory(in IncomingDelivery delivery, MemoryLimit limit)
    {
        var error = Owner.Memory.Refuse(limit);
        Observer?.OnRefused(limit == MemoryLimit.WholeBudget ? MessageRefusal.TooLarge : MessageRefusal.Memory);
        LinkLog.DeliveryRefused(Owner, Handle, delivery.DeliveryId, error);
        if (delivery.Settled)
        {
            // A settled message has no outcome to carry the error, so the end of the link does.
            End(error);
            return;
        }

        Outbox.SendDisposition(
            Session, isReceiver: true, delivery.DeliveryId, new DeliveryOutcome { Kind = OutcomeKind.Rejected, Error = error });
    }

    /// <summary>Restores the full credit.</summary>
    private void SendCredit()
    {
        lock (Outbox.Lock)
        {
            // Read under the lock, so that a later flow frame never has an older count.
            var deliveryCount = Volatile.Read(ref _deliveryCount);
            if (!IsClosed)
            {
                Outbox.SendFlow(Session, new LinkFlow(Handle, deliveryCount, _credit, Drain: false));
                Volatile.Write(ref _countAtLastFlow, deliveryCount);
            }
        }
    }

    private void DropPartial()
    {
        _partial = null;
        DropContent();
    }

    private void DropContent()
    {
        _chunks = null;
        Return(_content.Take());
        ReleaseCharge();
    }

    private static void Return(ArraySegment<byte> content)
    {
        if (content.Array!.Length > 0)
        {
            ArrayPool<byte>.Shared.Return(content.Array);
        }
    }

    /// <summary>What is known about a delivery of several frames, apart from its content.</summary>
    private sealed class Delivery(uint id, byte[] tag, uint messageFormat)
    {
        public uint Id { get; } = id;

        public byte[] Tag { get; } = tag;

        public uint MessageFormat { get; } = messageFormat;

        /// <summary>The bytes that have arrived, also those that were not kept.</summary>
        public long Length { get; set; }

        public bool IsSettled { get; set; }

        public byte[] TransactionId { get; set; } = [];

        public Problem Problem { get; set; }
    }
}
