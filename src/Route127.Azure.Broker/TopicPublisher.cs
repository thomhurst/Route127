using System.Runtime.InteropServices;

namespace Route127.Azure.Broker;

/// <summary>Gives the messages that are sent to a topic to its subscriptions.</summary>
/// <remarks>
/// It first decides about every copy, without a lock, and reserves the size of each one as it makes it. After that nothing can
/// fail, so a send is accepted for all matching subscriptions or for none. Then it takes the lock of one subscription after the
/// other.
/// It looks for duplicates twice: first to spend no work and no space on them, and again when the topic accepts the messages,
/// because the same id can arrive on another connection in between. Only then are the ids remembered, since a send that fails
/// must not turn its own repetition into a duplicate.
/// A send that finds no space looks once more, because the original can have filled the topic or the memory budget. Like any other send, it is still
/// refused when the space belongs to a send that is not accepted yet.
/// </remarks>
internal sealed class TopicPublisher(
    TopicEntity topic, TimeProvider clock, IMessageRewriter rewriter, IMessagePropertyReaderFactory readers)
{
    // Lists that grew larger than this are not kept for the next send.
    private const int KeptEntries = 4_096;

    // The lists of the last send. A send takes them, so that one that runs at the same time creates its own. When both return
    // theirs, one of the two is dropped.
    private Lists? _spare;

    /// <summary>Publishes all messages, or none when it returns an error. Called without a lock.</summary>
    /// <param name="items">The messages, in order.</param>
    /// <param name="sequenceNumbers">Receives the number of each message in the topic.</param>
    /// <param name="transaction">The transaction, or null.</param>
    public BrokerError Publish(ReadOnlySpan<EnqueueItem> items, Span<long> sequenceNumbers, IBrokerTransaction? transaction)
    {
        var now = clock.GetUtcNow().UtcTicks;
        var error = topic.CheckCanSend();
        if (error.IsSuccess)
        {
            error = CheckOptions(items, transaction, now);
        }

        if (!error.IsSuccess)
        {
            return error;
        }

        // An exception, for example of a rule, leaves the lists to the garbage collector.
        var lists = Interlocked.Exchange(ref _spare, null) ?? new Lists();
        var isDuplicate = lists.StartDuplicates(items.Length);
        var reservation = new TopicReservation(topic.Size, topic.MaxSizeInBytes);
        try
        {
            if (topic.Duplicates is not null)
            {
                FindRepetitions(items, isDuplicate, lists);
                topic.FindDuplicates(items, isDuplicate, now);
            }

            error = CollectUnique(items, isDuplicate, lists, ref reservation);
            if (error.IsSuccess)
            {
                error = Store(items, isDuplicate, sequenceNumbers, lists, ref reservation);
            }
        }
        finally
        {
            reservation.Release();
        }

        lists.Clear();
        if (lists.Capacity <= KeptEntries)
        {
            Volatile.Write(ref _spare, lists);
        }

        return error;
    }

    private static BrokerError CheckOptions(ReadOnlySpan<EnqueueItem> items, IBrokerTransaction? transaction, long now)
    {
        foreach (ref readonly var item in items)
        {
            var error = MessageEntity.CheckSendOptions(item.Options, transaction);
            if (error.IsSuccess && MessageEntity.IsInFuture(item.Options.ScheduledEnqueueTime, now))
            {
                // The topic has to hold the message until its time, and then evaluate the rules.
                // https://github.com/thomhurst/Route127/issues/172
                error = MessageEntity.NotSupported("Scheduling messages on a topic");
            }

            if (error.IsSuccess && item.Options.SessionId is { } sessionId)
            {
                error = SessionManager.CheckSend(sessionId);
            }

            if (!error.IsSuccess)
            {
                return error;
            }
        }

        return default;
    }

    /// <summary>
    /// Finds the messages of a batch that repeat the id of an earlier one in it. They are duplicates whether or not the topic
    /// knows the id, so this needs no lock. It must compare ids as <see cref="DuplicateDetector.Add"/> does.
    /// </summary>
    private static void FindRepetitions(ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, Lists lists)
    {
        if (items.Length < 2)
        {
            return;
        }

        var ids = lists.StartIds(items.Length);
        for (var i = 0; i < items.Length; i++)
        {
            isDuplicate[i] = items[i].Options.MessageId is { Length: > 0 } id && !ids.Add(id);
        }
    }

    /// <summary>
    /// Decides which copies each subscription gets. When they do not fit, it looks for messages that became duplicates meanwhile,
    /// and tries again without them. Each try has fewer messages, so it ends.
    /// </summary>
    private BrokerError CollectUnique(
        ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, Lists lists, ref TopicReservation reservation)
    {
        while (true)
        {
            var error = Collect(items, isDuplicate, lists, ref reservation);
            if (error.Code is not (BrokerErrorCode.QuotaExceeded or BrokerErrorCode.ServerBusy) || topic.Duplicates is null)
            {
                return error;
            }

            reservation.Release();
            if (topic.FindDuplicates(items, isDuplicate, clock.GetUtcNow().UtcTicks) == 0)
            {
                return error;
            }

            lists.ClearCopies();
        }
    }

    /// <summary>Decides which copies each subscription gets. Stores nothing.</summary>
    private BrokerError Collect(
        ReadOnlySpan<EnqueueItem> items, ReadOnlySpan<bool> isDuplicate, Lists lists, ref TopicReservation reservation)
    {
        var messages = lists.StartMessages(items.Length);
        for (var i = 0; i < items.Length; i++)
        {
            messages[i] = new PublishedMessage(items[i].Message, items[i].Options.SessionId, readers);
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
                if (isDuplicate[i])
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
                    if (copy.TimeToLive is not null)
                    {
                        // Only an action can have set it. https://github.com/thomhurst/Route127/issues/27 supports it.
                        return MessageEntity.NotSupported("Message time-to-live");
                    }

                    if (!TryPrepare(copy, i, entity.Sessions is not null, ref messages[i], ref reservation, out var prepared))
                    {
                        return Refuse(reservation.Error);
                    }

                    reservation.AddRecord(prepared.GetOverhead(entity.Sessions is not null));
                    lists.Copies.Add(prepared);
                }
            }

            if (lists.Copies.Count > start)
            {
                lists.Targets.Add(new Target(entity, start, lists.Copies.Count - start));
            }
        }

        return reservation.TryAddRecords() ? default : Refuse(reservation.Error);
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
            var message = DeadLettering.AddReason(copy.Message, copy.DeadLetterReason, copy.DeadLetterDescription, rewriter);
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
        prepared = new TopicCopy(payload.Hold(), index, copy.SessionId, isDeadLettered);

        return true;
    }

    /// <summary>
    /// Adds the reason why a subscription cannot offer a message. A header that is too large comes first, because it counts in
    /// every subscription. The unchanged message therefore has the same reason in all of them.
    /// </summary>
    private EncodedMessage AddRefusal(EncodedMessage message) => DeadLettering.IsHeaderTooLarge(message)
        ? DeadLettering.AddReason(message, DeadLettering.HeaderSizeExceeded, DeadLettering.HeaderSizeExceededDescription, rewriter)
        : DeadLettering.AddReason(message, DeadLettering.SessionIdIsNull, DeadLettering.SessionIdIsNullDescription, rewriter);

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

        var reserved = ReferenceEquals(decided, published.Message) ? 0 : decided.Bytes.Length;
        if (!reservation.TryAdd(message.Bytes.Length - reserved, MemoryOverhead.Payload))
        {
            return null;
        }

        var payload = new TopicPayload(topic.Size, message);
        if (isUnchanged)
        {
            published.Payload = payload;
        }

        return payload;
    }

    // A message without copies reserves nothing, so a full topic accepts it, and so does a broker without memory when the topic
    // does not remember its id.
    private BrokerError Refuse(BrokerError error) => error.Code == BrokerErrorCode.QuotaExceeded
        ? new BrokerError(error.Code, $"The topic '{topic.Path}' has reached its maximum size.")
        : error;

    /// <summary>Accepts the messages and appends their copies, or stores nothing when it returns an error.</summary>
    private BrokerError Store(
        ReadOnlySpan<EnqueueItem> items, Span<bool> isDuplicate, Span<long> sequenceNumbers, Lists lists, ref TopicReservation reservation)
    {
        // Read after the rules, because it also starts the locks of messages that are delivered at once.
        var now = clock.GetUtcNow().UtcTicks;
        var error = topic.Accept(items, isDuplicate, now, out var firstNumber);
        if (!error.IsSuccess)
        {
            return error;
        }

        reservation.Commit();
        topic.UpdateTimer();
        if (topic.Duplicates is not null)
        {
            DropDuplicates(isDuplicate, lists);
        }

        var copies = CollectionsMarshal.AsSpan(lists.Copies);
        foreach (ref readonly var target in CollectionsMarshal.AsSpan(lists.Targets))
        {
            target.Entity.AddCopies(copies.Slice(target.Start, target.Count), firstNumber, now);
        }

        for (var i = 0; i < items.Length; i++)
        {
            sequenceNumbers[i] = firstNumber + i;
        }

        return default;
    }

    /// <summary>Removes the copies of messages that became duplicates while the rules were evaluated. Releasing them returns their size.</summary>
    private static void DropDuplicates(ReadOnlySpan<bool> isDuplicate, Lists lists)
    {
        var copies = CollectionsMarshal.AsSpan(lists.Copies);
        foreach (ref var target in CollectionsMarshal.AsSpan(lists.Targets))
        {
            var kept = target.Start;
            for (var i = target.Start; i < target.Start + target.Count; i++)
            {
                if (isDuplicate[copies[i].Index])
                {
                    copies[i].Payload.Release();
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
    private readonly record struct Target(MessageEntity Entity, int Start, int Count);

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

        // The ids of a batch to a topic that detects duplicates, and null until there is one.
        private HashSet<string>? _ids;

        public int Capacity => Math.Max(
            Math.Max(_messages.Length, Math.Max(_duplicates.Length, _ids?.Capacity ?? 0)), Math.Max(Copies.Capacity, Math.Max(Decided.Capacity, Targets.Capacity)));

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

        public HashSet<string> StartIds(int count)
        {
            _ids ??= new HashSet<string>(StringComparer.Ordinal);
            _ids.EnsureCapacity(count);

            return _ids;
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
            _ids?.Clear();
        }
    }
}
