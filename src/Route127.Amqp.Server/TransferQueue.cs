using System.Buffers;

namespace Route127.Amqp.Server;

/// <summary>The link fields of a flow frame. The outbox adds those of the session.</summary>
/// <param name="Handle">Our handle of the link.</param>
/// <param name="DeliveryCount">The delivery count of the link.</param>
/// <param name="LinkCredit">The credit of the link.</param>
/// <param name="Drain">The drain flag.</param>
internal readonly record struct LinkFlow(uint Handle, uint DeliveryCount, uint LinkCredit, bool Drain);

/// <summary>
/// The deliveries of one link that wait to be written. The link derives from it. <see cref="ConnectionOutbox"/>
/// owns the state and guards it with its lock.
/// </summary>
/// <param name="session">The session of the link.</param>
/// <param name="handle">Our handle of the link.</param>
internal abstract class TransferQueue(SessionWindow session, uint handle)
{
    public SessionWindow Session { get; } = session;

    public uint Handle { get; } = handle;

    /// <summary>The number of items that wait. <see cref="QueuedItems"/> has the items, and sets this and their places.</summary>
    internal int ItemCount { get; set; }

    /// <summary>The place of the first item in <see cref="QueuedItems"/>. Has no meaning when there is none.</summary>
    internal int FirstItem { get; set; }

    /// <summary>The place of the last item in <see cref="QueuedItems"/>. Has no meaning when there is none.</summary>
    internal int LastItem { get; set; }

    /// <summary>Counts the deliveries, or null. Set before the first one.</summary>
    internal ILinkObserver? Observer { get; private protected set; }

    /// <summary>The deliveries that were written and not reported to <see cref="Observer"/>. Only for the writer.</summary>
    internal int UnreportedDeliveries { get; set; }

    /// <summary>The flow frame at the end of the queue. Null when the last item is something else.</summary>
    internal TrailingFrame.Flow? LastFlow { get; set; }

    /// <summary>The number of bytes of the first item that have been handed to the writer.</summary>
    internal int Offset { get; set; }

    /// <summary>
    /// The segment of <see cref="Item.Rest"/> with the next byte of the first item, so that no frame has to look for it from the
    /// start. Null before the first frame that needs one.
    /// </summary>
    internal ReadOnlySequenceSegment<byte>? RestPosition { get; set; }

    /// <summary>Whether the first frame of the first item has been handed to the writer.</summary>
    internal bool IsStarted { get; set; }

    /// <summary>Whether the outbox has the queue in its turn list or in <see cref="SessionWindow.Parked"/>.</summary>
    internal bool IsScheduled { get; set; }

    /// <summary>Whether a delivery was refused since the last <see cref="OnWritable"/>.</summary>
    internal bool IsRefused { get; set; }

    /// <summary>Whether all deliveries that were refused are unsettled, so that they also need room for those.</summary>
    internal bool IsRefusedUnsettled { get; set; }

    /// <summary>Whether all deliveries that were refused are large, so that they also need the place of the only large one.</summary>
    internal bool IsRefusedLarge { get; set; }

    /// <summary>Whether the link takes no more deliveries.</summary>
    internal bool IsClosed { get; set; }

    /// <summary>Whether the detach has been handed to the writer. There is only one.</summary>
    internal bool IsDetachSent { get; set; }

    /// <summary>The delivery count of the link after everything that has been handed to the writer.</summary>
    internal uint DeliveryCount { get; set; }

    /// <summary>
    /// Tells the id of a delivery, just before its first frame is written. Ids are assigned that late because they must
    /// have no gaps and must follow the order on the wire, across all links of the session.
    /// </summary>
    /// <remarks>Called under the outbox lock, so it must be short and must not call the outbox or the broker.</remarks>
    protected internal virtual void OnDeliveryStarted(uint deliveryId, ReadOnlySpan<byte> deliveryTag, bool settled)
    {
    }

    /// <summary>Tells that a delivery can be accepted again after one was refused.</summary>
    /// <remarks>Called by the read loop, without a lock.</remarks>
    protected internal abstract void OnWritable();

    /// <summary>A delivery, or a frame that must follow the deliveries before it.</summary>
    internal readonly struct Item
    {
        /// <summary>The tag followed by the prefix, in a pooled array. Null when both are empty.</summary>
        public byte[]? Head { get; init; }

        public int TagLength { get; init; }

        public int PrefixLength { get; init; }

        public ReadOnlyMemory<byte> Payload { get; init; }

        /// <inheritdoc cref="LinkTransfer.Rest"/>
        public ReadOnlySequenceSegment<byte>? Rest { get; init; }

        public int RestLength { get; init; }

        public uint MessageFormat { get; init; }

        public bool Settled { get; init; }

        /// <summary>Whether the outbox counts the delivery in the memory budget.</summary>
        public bool IsCounted { get; init; }

        /// <inheritdoc cref="LinkTransfer.MessageCount"/>
        public int MessageCount { get; init; }

        /// <summary>When set, the item is this frame and not a delivery.</summary>
        public TrailingFrame? Trailing { get; init; }

        /// <summary>Whether the payload is not in one block.</summary>
        public bool IsLarge => Rest is not null;

        public int Length => PrefixLength + Payload.Length + RestLength;
    }
}

/// <summary>A frame about a link that must not pass the deliveries that were accepted before it.</summary>
internal abstract record TrailingFrame
{
    /// <summary>Answers a drain request. The outbox changes a queued one when a newer answer replaces it.</summary>
    public sealed record Flow(LinkFlow Link) : TrailingFrame
    {
        public LinkFlow Link { get; set; } = Link;
    }

    /// <summary>Ends the link.</summary>
    public sealed record Detach(AmqpErrorInfo? Error) : TrailingFrame;
}
