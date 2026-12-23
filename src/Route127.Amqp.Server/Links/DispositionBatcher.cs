namespace Route127.Amqp.Server.Links;

/// <summary>
/// Adds our dispositions to the control frames of a connection. When the last frame that waits is a disposition with the same
/// simple outcome for the delivery before, it is extended instead. Needs the outbox lock.
/// </summary>
/// <remarks>
/// Only <c>accepted</c> and <c>released</c> are merged, as Microsoft's library does:
/// https://github.com/Azure/azure-amqp/blob/a09e9eb5b166245a9fe11e64cb5f3f0d8657d835/src/AmqpSession.cs#L1021-L1028
/// </remarks>
internal sealed class DispositionBatcher
{
    // The last frame, or null when it cannot be extended.
    private SessionWindow? _session;
    private bool _isReceiver;
    private OutcomeKind _kind;
    private uint _first;
    private uint _last;
    private int _start;
    private int _end;

    public void Append(
        FrameBuffer frames, SessionWindow session, bool isReceiver, uint deliveryId, scoped in DeliveryOutcome outcome, int maxFrameSize)
    {
        // A range never wraps around, because the Python SDK loops over it with ordinary numbers.
        var canExtend = _session == session && _end == frames.Length && _isReceiver == isReceiver && _kind == outcome.Kind
            && outcome.TransactionId.IsEmpty && deliveryId != 0 && _last == deliveryId - 1;
        if (canExtend)
        {
            frames.Truncate(_start);
        }
        else
        {
            _first = deliveryId;
            _start = frames.Length;
        }

        if (!frames.TryAppend(FrameType.Amqp, session.Channel, new Frame(isReceiver, _first, deliveryId, outcome, withDetails: true), maxFrameSize))
        {
            frames.TryAppend(FrameType.Amqp, session.Channel, new Frame(isReceiver, _first, deliveryId, outcome, withDetails: false), maxFrameSize);
        }

        _session = outcome.Kind is OutcomeKind.Accepted or OutcomeKind.Released && outcome.TransactionId.IsEmpty ? session : null;
        _isReceiver = isReceiver;
        _kind = outcome.Kind;
        _last = deliveryId;
        _end = frames.Length;
    }

    /// <summary>Notes that the frames have been taken by the writer.</summary>
    public void Reset() => _session = null;

    /// <summary>A disposition that settles.</summary>
    private readonly ref struct Frame(bool isReceiver, uint first, uint last, DeliveryOutcome outcome, bool withDetails) : IAmqpPerformative
    {
        private readonly DeliveryOutcome _outcome = outcome;

        public void WriteTo(ref AmqpWriter writer)
        {
            writer.WriteDescriptor(AmqpDescriptor.Disposition);
            var list = writer.BeginList();
            writer.WriteBoolean(isReceiver);
            writer.WriteUInt32(first);
            writer.WriteUInt32(last);
            writer.WriteBoolean(true);
            OutcomeCodec.Write(ref writer, _outcome, withDetails);
            // "batchable" could be left out, but the Python SDK then fails when its network trace is on:
            // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/session.py#L350
            writer.WriteBoolean(false);
            writer.EndList(list, 6);
        }
    }
}
