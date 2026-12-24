using System.Diagnostics;
using System.Runtime.InteropServices;

namespace Route127.Azure.Broker;

/// <summary>Gives the messages that are sent to a topic to its subscriptions.</summary>
/// <remarks>
/// It first decides about every copy, without a lock, and reserves the size of each one as it makes it. After that only a lack of
/// memory can stop it, so a send is accepted for all matching subscriptions or for none. Then it takes the lock of one subscription after the
/// other.
/// It looks for duplicates twice: first to spend no work and no space on them, and again when the topic accepts the messages,
/// because the same id can arrive on another connection in between. Only then are the ids remembered, since a send that fails
/// must not turn its own repetition into a duplicate.
/// A send that finds no space looks once more, because the original can have filled the topic or the memory budget. Like any other send, it is still
/// refused when the space belongs to a send that is not accepted yet.
/// The topic holds a scheduled message until its time, and <see cref="PublishDue"/> then does the same without the checks. The
/// subscriptions and rules of that moment apply.
/// </remarks>
internal sealed partial class TopicPublisher(
    TopicEntity topic, TimeProvider clock, IMessageRewriter rewriter, IMessagePropertyReaderFactory readers, ReasonLog reasonLog)
{
    // Lists that grew larger than this are not kept for the next send.
    private const int KeptEntries = 4_096;

    // The time of a send without scheduled messages, so that it does not look at each message again.
    private const long NoneHeld = long.MaxValue;

    // The lists of the last send. A send takes them, so that one that runs at the same time creates its own. When both return
    // theirs, one of the two is dropped.
    private Lists? _spare;

    /// <summary>Publishes all messages, or none when it returns an error. Called without a lock.</summary>
    /// <param name="items">The messages, in order.</param>
    /// <param name="sequenceNumbers">Receives the number of each message in the topic.</param>
    /// <param name="forwarded">What the messages bring from another entity. The default value for those of clients.</param>
    public BrokerError Publish(ReadOnlySpan<EnqueueItem> items, Span<long> sequenceNumbers, in ForwardedValues forwarded)
    {
        var now = clock.GetUtcNow().UtcTicks;
        var error = topic.CheckCanSend();
        var hasHeld = false;
        if (error.IsSuccess)
        {
            error = CheckOptions(items, now, out hasHeld);
        }

        if (!error.IsSuccess)
        {
            return error;
        }

        // An exception, for example of a rule, leaves the lists to the garbage collector.
        var lists = Interlocked.Exchange(ref _spare, null) ?? new Lists();
        var isDuplicate = lists.StartDuplicates(items.Length);
        var reservation = new TopicReservation(topic.Size, topic.MaxSizeInBytes, forwarded.Credit);
        try
        {
            if (topic.Duplicates is not null)
            {
                topic.Duplicates.FindRepetitions(items, isDuplicate);
                topic.FindDuplicates(items, isDuplicate, now);
            }

            error = StoreUnique(items, isDuplicate, hasHeld ? now : NoneHeld, sequenceNumbers, forwarded, lists, ref reservation);
        }
        finally
        {
            reservation.Release();
        }

        topic.RecordRefusal(error.Code);
        Keep(lists);

        return error;
    }

    /// <summary>
    /// Gives scheduled messages to the subscriptions, now that their time has come. They were accepted before, so this cannot
    /// fail, whatever the limits are. Called without a lock.
    /// </summary>
    public void PublishDue(DueMessages due)
    {
        var lists = Interlocked.Exchange(ref _spare, null) ?? new Lists();
        var reservation = TopicReservation.ForAccepted(topic.Size, due.Bytes, due.Overhead);
        try
        {
            // The items have no scheduled time any more, so none of them is held again.
            var error = Collect(due.Items, lists.StartDuplicates(due.Count), NoneHeld, areChunksHeld: true, lists, ref reservation);
            Debug.Assert(error.IsSuccess, "A message that was accepted is refused.");
            reservation.Commit();
            lists.HoldChunks();
            Append(lists, due.FirstNumber, forwarded: default, clock.GetUtcNow().UtcTicks, due.Values);
        }
        finally
        {
            reservation.Release();

            // The copies hold the chunks now, or nobody does.
            foreach (ref readonly var item in due.Items)
            {
                item.Message.ReleaseChunks(topic.Size.Memory);
            }
        }

        Keep(lists);
    }

    /// <summary>Whether the topic holds a message until its scheduled time.</summary>
    /// <param name="item">The message.</param>
    /// <param name="sentAt">
    /// The time in UTC ticks. One send uses the same time for every decision, because it takes time and the message can become due. <see cref="NoneHeld"/> when it has no such message.
    /// </param>
    public static bool IsHeld(in EnqueueItem item, long sentAt) =>
        sentAt != NoneHeld && MessageEntity.IsInFuture(item.Options.ScheduledEnqueueTime, sentAt);

    /// <summary>Returns what holding the scheduled messages takes. A duplicate takes nothing.</summary>
    private static (long Bytes, long Overhead) GetHeldCharge(
        ReadOnlySpan<EnqueueItem> items, ReadOnlySpan<bool> isDuplicate, long sentAt, bool areChunksHeld)
    {
        var bytes = 0L;
        var overhead = 0L;
        for (var i = 0; sentAt != NoneHeld && i < items.Length; i++)
        {
            if (!isDuplicate[i] && IsHeld(items[i], sentAt))
            {
                bytes += items[i].Message.Length;
                overhead += TopicSchedule.GetOverhead(items[i].Options.SessionId)
                    + items[i].Message.GetChunkOverhead(withChunks: !areChunksHeld);
            }
        }

        return (bytes, overhead);
    }

    /// <summary>Checks the options of one message.</summary>
    public static BrokerError CheckOptions(in SendOptions options) =>
        options.SessionId is { } sessionId ? SessionManager.CheckSend(sessionId) : default;

    private static BrokerError CheckOptions(ReadOnlySpan<EnqueueItem> items, long sentAt, out bool hasHeld)
    {
        hasHeld = false;
        foreach (ref readonly var item in items)
        {
            hasHeld |= IsHeld(item, sentAt);
            var error = CheckOptions(item.Options);
            if (!error.IsSuccess)
            {
                return error;
            }
        }

        return default;
    }

    /// <summary>Keeps the lists for the next send, unless they have grown too large.</summary>
    private void Keep(Lists lists)
    {
        lists.Clear();
        if (lists.Capacity <= KeptEntries)
        {
            Volatile.Write(ref _spare, lists);
        }
    }

    /// <summary>
    /// Decides which copies each subscription gets, and stores them. When they or the ids do not fit, it looks for messages that
    /// became duplicates meanwhile, and tries again without them. Each try has fewer messages, so it ends. Before that, it tries
    /// again for as long as expired messages can make room.
    /// </summary>
    private BrokerError StoreUnique(
        ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, long sentAt, Span<long> sequenceNumbers, in ForwardedValues forwarded,
        Lists lists, ref TopicReservation reservation)
    {
        while (true)
        {
            var duplicates = isDuplicate.Count(true);
            var error = Collect(items, isDuplicate, sentAt, forwarded.AreChunksHeld, lists, ref reservation);
            if (error.IsSuccess)
            {
                error = Store(items, isDuplicate, sentAt, sequenceNumbers, forwarded, lists, ref reservation);
            }

            if (error.Code is not (BrokerErrorCode.QuotaExceeded or BrokerErrorCode.ServerBusy or BrokerErrorCode.MessageSizeExceeded))
            {
                return error;
            }

            reservation.Release();
            if (topic.RemoveExpired())
            {
                lists.ClearCopies();
                continue;
            }

            if (topic.Duplicates is null)
            {
                return error;
            }

            // A refused store can have found some of the duplicates already, so all of them are counted.
            topic.FindDuplicates(items, isDuplicate, clock.GetUtcNow().UtcTicks);
            if (isDuplicate.Count(true) == duplicates)
            {
                return error;
            }

            lists.ClearCopies();
        }
    }

    /// <summary>
    /// Decides which copies each subscription gets, and reserves the space of the messages that the topic holds. Stores nothing.
    /// </summary>
    private BrokerError Collect(
        ReadOnlySpan<EnqueueItem> items, ReadOnlySpan<bool> isDuplicate, long sentAt, bool areChunksHeld, Lists lists,
        ref TopicReservation reservation)
    {
        var (heldBytes, heldOverhead) = GetHeldCharge(items, isDuplicate, sentAt, areChunksHeld);
        if ((heldBytes | heldOverhead) != 0 && !reservation.TryAdd(heldBytes, heldOverhead))
        {
            return Refuse(reservation.Error);
        }

        var messages = lists.StartMessages(items.Length);
        for (var i = 0; i < items.Length; i++)
        {
            messages[i] = new PublishedMessage(items[i].Message, items[i].Options, readers, areChunksHeld);
        }

        // One snapshot of the subscriptions, and one of the rules of each, so that a batch never sees half of a change.
        var subscriptions = topic.Subscriptions;
        for (var s = 0; s < subscriptions.Count; s++)
        {
            var subscription = subscriptions[s];
            var entity = subscription.Entity;
            var rules = subscription.Rules;
            if (rules.IsEmpty || !entity.IsCollecting)
            {
                continue;
            }

            var deadLetterOnError = subscription.Description.DeadLetteringOnFilterEvaluationExceptions ?? true;
            var start = lists.Copies.Count;
            for (var i = 0; i < messages.Length; i++)
            {
                if (isDuplicate[i] || IsHeld(items[i], sentAt))
                {
                    continue;
                }

                lists.Decided.Clear();
                if (!SubscriptionCopies.Add(ref messages[i], rules, deadLetterOnError, rewriter, ref reservation, lists.Decided))
                {
                    return Refuse(reservation.Error);
                }

                foreach (var copy in lists.Decided)
                {
                    if (!TryPrepare(copy, i, entity.Sessions is not null, ref messages[i], ref reservation, out var prepared))
                    {
                        return Refuse(reservation.Error);
                    }

                    reservation.AddPending(0, prepared.GetOverhead(entity.Sessions is not null));
                    lists.Copies.Add(prepared);
                }
            }

            if (lists.Copies.Count > start)
            {
                lists.Targets.Add(new Target(entity, start, lists.Copies.Count - start));
            }
        }

        return reservation.TryAddPending() ? default : Refuse(reservation.Error);
    }

    /// <summary>
    /// Adds the reason to a copy for the dead-letter subqueue, and reserves the size of a payload that is new. Returns false when it
    /// does not fit.
    /// </summary>
    private bool TryPrepare(
        in SubscriptionCopy copy, int index, bool requiresSession, ref PublishedMessage published, ref TopicReservation reservation,
        out TopicCopy prepared)
    {
        TopicPayload? payload;
        var isDeadLettered = true;
        if (copy.DeadLetterReason is not null)
        {
            var message = DeadLettering.AddReason(copy.Message, copy.DeadLetterReason, copy.DeadLetterDescription, rewriter, reasonLog);
            payload = GetPayload(message, copy.Message, ref published, ref reservation);
        }
        else if (DeadLettering.IsHeaderTooLarge(copy.Message) || (requiresSession && copy.SessionId is null))
        {
            // The sender's message is accepted, but no consumer can have this copy.
            payload = ReferenceEquals(copy.Message, published.Message)
                ? published.DeadLettered ??= GetPayload(AddRefusal(copy.Message), copy.Message, ref published, ref reservation)
                : GetPayload(AddRefusal(copy.Message), copy.Message, ref published, ref reservation);
        }
        else
        {
            payload = GetPayload(copy.Message, copy.Message, ref published, ref reservation);
            isDeadLettered = false;
        }

        if (payload is null)
        {
            prepared = default;
            return false;
        }

        // When the send is refused, nobody releases this hold: the payload is dropped, and its reserved size is returned as a whole.
        prepared = new TopicCopy(payload.Hold(), index, copy.SessionId, copy.TimeToLive, isDeadLettered);

        return true;
    }

    /// <summary>
    /// Adds the reason why a subscription cannot offer a message. A header that is too large comes first, because it counts in
    /// every subscription. The unchanged message therefore has the same reason in all of them.
    /// </summary>
    private EncodedMessage AddRefusal(EncodedMessage message) => DeadLettering.IsHeaderTooLarge(message)
        ? DeadLettering.AddReason(message, DeadLettering.HeaderSizeExceeded, DeadLettering.HeaderSizeExceededDescription, rewriter, reasonLog)
        : DeadLettering.AddReason(message, DeadLettering.SessionIdIsNull, DeadLettering.SessionIdIsNullDescription, rewriter, reasonLog);

    /// <summary>
    /// Returns the payload that all unchanged copies share, or a new one for a changed copy. Null when a new one does not fit.
    /// </summary>
    /// <param name="message">The message to store.</param>
    /// <param name="decided">The message before a reason was added. When a rule changed it, its size is already reserved.</param>
    /// <param name="published">The message of the sender.</param>
    /// <param name="reservation">Gets the size that is not reserved yet.</param>
    private TopicPayload? GetPayload(
        EncodedMessage message, EncodedMessage decided, ref PublishedMessage published, ref TopicReservation reservation)
    {
        var isUnchanged = ReferenceEquals(message, published.Message);
        if (isUnchanged && published.Payload is { } shared)
        {
            return shared;
        }

        if (isUnchanged)
        {
            reservation.AddPending(message.Length, MemoryOverhead.Payload + published.ReserveChunks());

            return published.Payload = new TopicPayload(topic.Size, message);
        }

        // With the size of a changed copy, its chunks are reserved too.
        var (reserved, chunks) = ReferenceEquals(decided, published.Message) ? (0, published.ReserveChunks()) : (decided.Length, 0);

        return reservation.TryAdd(message.Length - reserved, MemoryOverhead.Payload + chunks) ? new TopicPayload(topic.Size, message) : null;
    }

    // A message without copies reserves nothing, so a full topic accepts it, and so does a broker without memory when the topic
    // does not remember its id.
    public BrokerError Refuse(BrokerError error) => error.Code == BrokerErrorCode.QuotaExceeded
        ? new BrokerError(error.Code, $"The topic '{topic.Path}' has reached its maximum size.")
        : error;

    /// <summary>Accepts the messages and appends their copies, or stores nothing when it returns an error.</summary>
    private BrokerError Store(
        ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, long sentAt, Span<long> sequenceNumbers, in ForwardedValues forwarded,
        Lists lists, ref TopicReservation reservation)
    {
        var reserved = topic.Duplicates is null ? default : GetHeldCharge(items, isDuplicate, sentAt, forwarded.AreChunksHeld);

        // Read after the rules, because it also starts the locks of messages that are delivered at once.
        var now = clock.GetUtcNow().UtcTicks;
        var error = topic.Accept(items, isDuplicate, sentAt, now, forwarded, reservation.Credit, out var firstNumber);
        if (!error.IsSuccess)
        {
            return error;
        }

        reservation.Commit();
        lists.HoldChunks();
        topic.UpdateTimer();
        if (topic.Duplicates is not null)
        {
            DropDuplicates(isDuplicate, lists);
            var held = GetHeldCharge(items, isDuplicate, sentAt, forwarded.AreChunksHeld);
            if (held != reserved)
            {
                topic.Size.Release(reserved.Bytes - held.Bytes, reserved.Overhead - held.Overhead);
            }
        }

        Append(lists, firstNumber, forwarded, now, activated: default);
        for (var i = 0; i < items.Length; i++)
        {
            sequenceNumbers[i] = firstNumber + i;
        }

        return default;
    }

    /// <summary>
    /// Appends the copies to their subscriptions. When there is no memory for those of one subscription, the others still get theirs, and
    /// the sender learns that not all have.
    /// </summary>
    /// <exception cref="OutOfMemoryException">Some subscriptions do not have their copies, which no longer count.</exception>
    private static void Append(
        Lists lists, long firstNumber, in ForwardedValues forwarded, long now, ReadOnlySpan<ActivatedValues> activated)
    {
        OutOfMemoryException? failure = null;
        var copies = CollectionsMarshal.AsSpan(lists.Copies);
        foreach (ref readonly var target in CollectionsMarshal.AsSpan(lists.Targets))
        {
            var own = copies.Slice(target.Start, target.Count);
            try
            {
                target.Entity.AddCopies(own, firstNumber, forwarded, now, activated);
            }
            catch (OutOfMemoryException exception)
            {
                target.Entity.DropCopies(own);
                failure = exception;
            }
        }

        if (failure is not null)
        {
            throw failure;
        }
    }

    /// <summary>Removes the copies of messages that became duplicates while the rules were evaluated, and returns what they reserved.</summary>
    private void DropDuplicates(ReadOnlySpan<bool> isDuplicate, Lists lists)
    {
        var copies = CollectionsMarshal.AsSpan(lists.Copies);
        foreach (ref var target in CollectionsMarshal.AsSpan(lists.Targets))
        {
            var kept = target.Start;
            for (var i = target.Start; i < target.Start + target.Count; i++)
            {
                if (isDuplicate[copies[i].Index])
                {
                    copies[i].Drop(target.Entity.Sessions is not null, topic.Size);
                }
                else
                {
                    copies[kept++] = copies[i];
                }
            }

            target = target with { Count = kept - target.Start };
        }
    }

    /// <summary>A subscription and its part of <see cref="Lists.Copies"/>.</summary>
    /// <param name="Entity">The subscription.</param>
    /// <param name="Start">The position of its first copy.</param>
    /// <param name="Count">The number of its copies.</param>
    /// <param name="Stored">Where a commit has stored them.</param>
    private readonly record struct Target(MessageEntity Entity, int Start, int Count, MessageEntity.StoredCopies Stored = default);

    /// <summary>What a send collects before it stores anything. Kept for the next one, so that a send does not allocate it.</summary>
    private sealed class Lists
    {
        // The copies of one message for one subscription.
        public readonly List<SubscriptionCopy> Decided = [];
        public readonly List<TopicCopy> Copies = [];
        public readonly List<Target> Targets = [];

        private PublishedMessage[] _messages = new PublishedMessage[1];
        private int _messageCount;

        // One value per message. Can have values of an earlier send.
        private bool[] _duplicates = new bool[1];

        public int Capacity => Math.Max(
            Math.Max(_messages.Length, _duplicates.Length), Math.Max(Copies.Capacity, Math.Max(Decided.Capacity, Targets.Capacity)));

        public Span<PublishedMessage> StartMessages(int count)
        {
            if (count > _messages.Length)
            {
                _messages = new PublishedMessage[count];
            }

            _messageCount = count;

            return _messages.AsSpan(0, count);
        }

        /// <summary>Returns one value per message, all false. Its cost does not depend on the size of earlier sends.</summary>
        public Span<bool> StartDuplicates(int count)
        {
            if (count > _duplicates.Length)
            {
                _duplicates = new bool[count];
            }

            var duplicates = _duplicates.AsSpan(0, count);
            duplicates.Clear();

            return duplicates;
        }

        /// <summary>
        /// Makes the payloads hold the chunks of large messages. Called when nothing can fail any more, and before the first copy is
        /// stored, because a consumer can remove that one before the next is stored.
        /// </summary>
        public void HoldChunks()
        {
            var hasChunks = false;
            foreach (ref readonly var message in _messages.AsSpan(0, _messageCount))
            {
                hasChunks |= message.Message is ChunkedMessage;
            }

            if (!hasChunks)
            {
                return;
            }

            foreach (ref readonly var copy in CollectionsMarshal.AsSpan(Copies))
            {
                if (copy.Payload.MustHoldChunks)
                {
                    copy.Payload.HoldChunks(_messages[copy.Index].TakeReservedChunks());
                }
            }
        }

        /// <summary>Lets go of all copies, to collect them again.</summary>
        public void ClearCopies()
        {
            Decided.Clear();
            Copies.Clear();
            Targets.Clear();
        }

        /// <summary>Lets go of all messages and entities.</summary>
        public void Clear()
        {
            ClearCopies();
            _messages.AsSpan(0, _messageCount).Clear();
            _messageCount = 0;
        }
    }
}
