using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;

namespace Route127.Azure.Broker;

/// <summary>A topic with its subscriptions.</summary>
/// <remarks>It does not accept messages yet: https://github.com/thomhurst/Route127/issues/21.</remarks>
internal sealed class TopicEntity : IMessageEntity
{
    // Guards the times and the counts. The same rules apply as for the lock of a MessageEntity, and neither is taken while
    // the other is held.
    private readonly Lock _lock = new();

    // Changes under the namespace lock, so one internal lock is enough. Lookups take none.
    private readonly ConcurrentDictionary<string, Subscription> _subscriptions =
        new(concurrencyLevel: 1, capacity: 1, StringComparer.OrdinalIgnoreCase);

    private readonly SortedSnapshot<Subscription> _sorted;
    private volatile EntitySettings _settings;
    private volatile bool _isDeleted;
    private EntityTimes _times;
    private int _subscriptionCount;
    private int _sqlFilterCount;
    private int _correlationFilterCount;

    /// <summary>Creates a topic without subscriptions.</summary>
    /// <param name="id">The internal id, which gives the order of locks.</param>
    /// <param name="settings">The settings.</param>
    /// <param name="createdTicks">The time of creation, from <see cref="EntityTimes.GetTicks"/>. Passed in, because the caller holds a lock.</param>
    public TopicEntity(long id, EntitySettings settings, long createdTicks)
    {
        Id = id;
        Path = settings.Description.Name;
        _settings = settings;
        _sorted = new SortedSnapshot<Subscription>(_subscriptions);
        _times = new EntityTimes(createdTicks);
    }

    /// <summary>The internal id. Entity locks are taken in ascending order of it.</summary>
    public long Id { get; }

    public string Path { get; }

    public EntityKind Kind => EntityKind.Topic;

    public ISessionManager? Sessions => null;

    public TopicDescription Description => (TopicDescription)_settings.Description;

    /// <summary>The size limit of one message at this moment, also for the subscriptions.</summary>
    public long MaxMessageSizeInBytes => _settings.MaxMessageSizeInBytes;

    /// <summary>The subscriptions at this moment, sorted by name.</summary>
    public IReadOnlyList<Subscription> Subscriptions => _sorted.Get();

    public BrokerResult<long> GetSendLimit()
    {
        // One read, so that the status and the limit belong together.
        var settings = _settings;
        var error = _isDeleted ? EntityErrors.NotFound(Path) : settings.CanSend ? default : EntityErrors.Disabled(Path);

        return new BrokerResult<long>(error, error.IsSuccess ? settings.MaxMessageSizeInBytes : 0);
    }

    public SendResult Enqueue(EncodedMessage message, in SendOptions options, IBrokerTransaction? transaction = null)
    {
        ArgumentNullException.ThrowIfNull(message);

        return new SendResult(RefuseSend(), 0);
    }

    public BrokerError EnqueueBatch(ReadOnlySpan<EnqueueItem> items, Span<long> sequenceNumbers, IBrokerTransaction? transaction = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(sequenceNumbers.Length, items.Length);

        return RefuseSend();
    }

    public BrokerError CancelScheduled(ReadOnlySpan<long> sequenceNumbers, IBrokerTransaction? transaction = null) =>
        Refuse(BrokerErrorCode.NotSupported, "Cancelling scheduled messages is not supported yet.");

    public SendResult EnqueueTransfer(string destinationPath, EncodedMessage message, in SendOptions options, IBrokerTransaction transaction) =>
        new(Refuse(BrokerErrorCode.NotSupported, "Sending via another entity is not supported yet."), 0);

    public BrokerResult<IConsumer> AddConsumer(IDeliverySink sink, in ConsumerOptions options) => new(RefuseReceive(), null);

    public BrokerError Settle(Guid lockToken, in Settlement settlement, IBrokerTransaction? transaction = null) => RefuseReceive();

    public BrokerResult<DateTimeOffset> RenewLock(Guid lockToken) => new(RefuseReceive(), default);

    public BrokerResult<int> Peek(long fromSequenceNumber, string? sessionId, Span<OutgoingDelivery> destination) =>
        new(RefuseReceive(), 0);

    public BrokerResult<int> ReceiveBySequenceNumber(
        ReadOnlySpan<long> sequenceNumbers, ReceiveMode mode, string? sessionId, Span<OutgoingDelivery> destination) =>
        new(RefuseReceive(), 0);

    public BrokerResult<int> DeleteMessages(int maxCount, DateTimeOffset enqueuedBefore, string? sessionId) => new(RefuseReceive(), 0);

    /// <summary>Finds a subscription. Takes no lock and does not allocate.</summary>
    public bool TryGetSubscription(ReadOnlySpan<char> name, [NotNullWhen(true)] out Subscription? subscription) =>
        _subscriptions.GetAlternateLookup<ReadOnlySpan<char>>().TryGetValue(name, out subscription);

    /// <summary>Checks that there is room for one more subscription. Called under the namespace lock.</summary>
    public BrokerError CheckSubscriptionLimit() => _subscriptions.Count < EntityLimits.SubscriptionsPerTopic
        ? default
        : EntityErrors.LimitReached($"The topic '{Path}'", EntityLimits.SubscriptionsPerTopic, "subscriptions");

    /// <summary>Checks that there is room for the filter of a new or changed rule. Called under the namespace lock.</summary>
    /// <param name="removed">The rule that it replaces, or null.</param>
    /// <param name="added">The rule.</param>
    public BrokerError CheckFilterLimit(StoredRule? removed, StoredRule added)
    {
        var isCorrelation = IsCorrelation(added);
        if (removed is not null && IsCorrelation(removed) == isCorrelation)
        {
            return default;
        }

        // The counts change only under the namespace lock, so they can be read without the lock of the topic.
        var (count, limit, items) = isCorrelation
            ? (_correlationFilterCount, EntityLimits.CorrelationFiltersPerTopic, "correlation filters")
            : (_sqlFilterCount, EntityLimits.SqlFiltersPerTopic, "SQL filters");

        return count < limit ? default : EntityErrors.LimitReached($"The topic '{Path}'", limit, items);
    }

    /// <summary>
    /// Adds a complete subscription, which counts as an access. The name must be free. Called under the namespace lock.
    /// </summary>
    public void AddSubscription(Subscription subscription, long nowTicks)
    {
        lock (_lock)
        {
            _times.MarkAccessed(nowTicks);
            _subscriptionCount++;
            foreach (var rule in subscription.Rules)
            {
                CountFilter(rule, 1);
            }
        }

        _subscriptions[subscription.Description.Name] = subscription;
        _sorted.Invalidate();
    }

    /// <summary>Removes a subscription of this topic. Called under the namespace lock.</summary>
    public void RemoveSubscription(Subscription subscription)
    {
        _subscriptions.TryRemove(subscription.Description.Name, out _);
        _sorted.Invalidate();
        lock (_lock)
        {
            _subscriptionCount--;
            foreach (var rule in subscription.Rules)
            {
                CountFilter(rule, -1);
            }
        }
    }

    /// <summary>Counts the filter of a changed rule in one step. Called under the namespace lock.</summary>
    /// <param name="removed">The rule that is gone, or null.</param>
    /// <param name="added">The rule that is new, or null.</param>
    public void OnRuleChanged(StoredRule? removed, StoredRule? added)
    {
        lock (_lock)
        {
            CountFilter(removed, -1);
            CountFilter(added, 1);
        }
    }

    /// <summary>Replaces the settings. Called under the namespace lock.</summary>
    public void Update(EntitySettings settings, long nowTicks)
    {
        lock (_lock)
        {
            _settings = settings;
            _times.MarkUpdated(nowTicks);
        }
    }

    /// <summary>Makes every later operation fail. The subscriptions are deleted one by one. Called under the namespace lock.</summary>
    public void Delete() => _isDeleted = true;

    /// <summary>Returns the counts and times, or null when the topic was deleted.</summary>
    public EntityRuntimeInfo? GetRuntimeInfo()
    {
        lock (_lock)
        {
            // The size stays 0 until the topic distributes messages: https://github.com/thomhurst/Route127/issues/21.
            return _isDeleted
                ? null
                : new EntityRuntimeInfo(
                    0, 0, 0, 0, 0, 0, _subscriptionCount, _times.CreatedAt, _times.UpdatedAt, _times.AccessedAt,
                    _sqlFilterCount, _correlationFilterCount);
        }
    }

    // The service counts the filters that match everything or nothing as SQL filters.
    private static bool IsCorrelation(StoredRule rule) => rule.Description.Filter is CorrelationFilter;

    private void CountFilter(StoredRule? rule, int change)
    {
        if (rule is null)
        {
            return;
        }

        if (IsCorrelation(rule))
        {
            _correlationFilterCount += change;
        }
        else
        {
            _sqlFilterCount += change;
        }
    }

    private BrokerError RefuseSend() =>
        !_isDeleted && !_settings.CanSend
            ? EntityErrors.Disabled(Path)
            : Refuse(BrokerErrorCode.NotSupported, "Publishing to topics is not implemented yet.");

    private BrokerError RefuseReceive() =>
        Refuse(BrokerErrorCode.NotAllowed, "A topic has no messages to receive. Use one of its subscriptions.");

    private BrokerError Refuse(BrokerErrorCode code, string detail) =>
        _isDeleted ? EntityErrors.NotFound(Path) : new BrokerError(code, detail);
}
