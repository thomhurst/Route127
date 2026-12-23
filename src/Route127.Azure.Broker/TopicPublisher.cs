using System.Runtime.InteropServices;

namespace Route127.Azure.Broker;

/// <summary>Gives the messages that are sent to a topic to its subscriptions.</summary>
/// <remarks>
/// It first decides about every copy, without a lock, and reserves their size. After that nothing can fail, so a send is accepted
/// for all matching subscriptions or for none. Then it takes the lock of one subscription after the other.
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
        var error = topic.CheckCanSend();
        if (error.IsSuccess)
        {
            error = CheckOptions(items, transaction);
        }

        if (!error.IsSuccess)
        {
            return error;
        }

        // An exception, for example of a rule, leaves the lists to the garbage collector.
        var lists = Interlocked.Exchange(ref _spare, null) ?? new Lists();
        error = Collect(items, lists);
        if (error.IsSuccess)
        {
            error = Store(items.Length, sequenceNumbers, lists);
        }

        lists.Clear();
        if (lists.Capacity <= KeptEntries)
        {
            Volatile.Write(ref _spare, lists);
        }

        return error;
    }

    private BrokerError CheckOptions(ReadOnlySpan<EnqueueItem> items, IBrokerTransaction? transaction)
    {
        var now = clock.GetUtcNow().UtcTicks;
        foreach (ref readonly var item in items)
        {
            var error = MessageEntity.CheckSendOptions(item.Options, transaction, now);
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

    /// <summary>Decides which copies each subscription gets. Stores nothing.</summary>
    private BrokerError Collect(ReadOnlySpan<EnqueueItem> items, Lists lists)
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
                lists.Decided.Clear();
                SubscriptionCopies.Add(ref messages[i], rules, deadLetterOnError, rewriter, lists.Decided);
                foreach (var copy in lists.Decided)
                {
                    if (copy.TimeToLive is not null)
                    {
                        // Only an action can have set it. https://github.com/thomhurst/Route127/issues/27 supports it.
                        return MessageEntity.NotSupported("Message time-to-live");
                    }

                    lists.Copies.Add(Prepare(copy, i, entity.Sessions is not null, ref messages[i], ref lists.Bytes));
                }
            }

            if (lists.Copies.Count > start)
            {
                lists.Targets.Add(new Target(entity, start, lists.Copies.Count - start));
            }
        }

        return default;
    }

    /// <summary>Adds the reason to a copy for the dead-letter subqueue, and counts the size of a payload that is new.</summary>
    private TopicCopy Prepare(in SubscriptionCopy copy, int index, bool requiresSession, ref PublishedMessage published, ref long bytes)
    {
        TopicPayload payload;
        var isDeadLettered = true;
        if (copy.DeadLetterReason is not null)
        {
            var message = DeadLettering.AddReason(copy.Message, copy.DeadLetterReason, copy.DeadLetterDescription, rewriter);
            payload = GetPayload(message, ref published, ref bytes);
        }
        else if (DeadLettering.IsHeaderTooLarge(copy.Message) || (requiresSession && copy.SessionId is null))
        {
            // The sender's message is accepted, but no consumer can have this copy.
            payload = ReferenceEquals(copy.Message, published.Message)
                ? published.DeadLettered ??= GetPayload(AddRefusal(copy.Message), ref published, ref bytes)
                : GetPayload(AddRefusal(copy.Message), ref published, ref bytes);
        }
        else
        {
            payload = GetPayload(copy.Message, ref published, ref bytes);
            isDeadLettered = false;
        }

        // When the send is refused, nobody releases this hold: the payload is dropped, and its reserved size is returned as a whole.
        return new TopicCopy(payload.Hold(), index, copy.SessionId, isDeadLettered);
    }

    /// <summary>
    /// Adds the reason why a subscription cannot offer a message. A header that is too large comes first, because it counts in
    /// every subscription. The unchanged message therefore has the same reason in all of them.
    /// </summary>
    private EncodedMessage AddRefusal(EncodedMessage message) => DeadLettering.IsHeaderTooLarge(message)
        ? DeadLettering.AddReason(message, DeadLettering.HeaderSizeExceeded, DeadLettering.HeaderSizeExceededDescription, rewriter)
        : DeadLettering.AddReason(message, DeadLettering.SessionIdIsNull, DeadLettering.SessionIdIsNullDescription, rewriter);

    /// <summary>Returns the payload that all unchanged copies share, or a new one for a changed copy.</summary>
    private TopicPayload GetPayload(EncodedMessage message, ref PublishedMessage published, ref long bytes)
    {
        var isUnchanged = ReferenceEquals(message, published.Message);
        if (isUnchanged && published.Payload is { } shared)
        {
            return shared;
        }

        bytes += message.Bytes.Length;
        var payload = new TopicPayload(topic.Size, message);
        if (isUnchanged)
        {
            published.Payload = payload;
        }

        return payload;
    }

    /// <summary>Accepts the messages and appends their copies, or stores nothing when it returns an error.</summary>
    private BrokerError Store(int count, Span<long> sequenceNumbers, Lists lists)
    {
        // A message without copies takes no space, so a full topic accepts it.
        if (lists.Bytes > 0 && !topic.Size.TryReserve(lists.Bytes, topic.MaxSizeInBytes))
        {
            return new BrokerError(BrokerErrorCode.QuotaExceeded, $"The topic '{topic.Path}' has reached its maximum size.");
        }

        // Read after the rules, because it also starts the locks of messages that are delivered at once.
        var now = clock.GetUtcNow().UtcTicks;
        var error = topic.Accept(count, now, out var firstNumber);
        if (!error.IsSuccess)
        {
            topic.Size.Release(lists.Bytes);
            return error;
        }

        var copies = CollectionsMarshal.AsSpan(lists.Copies);
        foreach (ref readonly var target in CollectionsMarshal.AsSpan(lists.Targets))
        {
            target.Entity.AddCopies(copies.Slice(target.Start, target.Count), firstNumber, now);
        }

        for (var i = 0; i < count; i++)
        {
            sequenceNumbers[i] = firstNumber + i;
        }

        return default;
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

        // The size of all payloads, each counted once.
        public long Bytes;

        private PublishedMessage[] _messages = new PublishedMessage[1];
        private int _messageCount;

        public int Capacity => Math.Max(_messages.Length, Math.Max(Copies.Capacity, Math.Max(Decided.Capacity, Targets.Capacity)));

        public Span<PublishedMessage> StartMessages(int count)
        {
            if (count > _messages.Length)
            {
                _messages = new PublishedMessage[count];
            }

            _messageCount = count;

            return _messages.AsSpan(0, count);
        }

        /// <summary>Lets go of all messages and entities.</summary>
        public void Clear()
        {
            Decided.Clear();
            Copies.Clear();
            Targets.Clear();
            _messages.AsSpan(0, _messageCount).Clear();
            _messageCount = 0;
            Bytes = 0;
        }
    }
}
