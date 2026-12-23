using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Route127.Amqp.Server;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>Counts the messages that clients send, receive and settle, for the metrics of one server.</summary>
/// <remarks>
/// Any thread can use it. Never call it under an entity lock, because a listener runs inside the call. A counter without a
/// listener costs one check.
/// </remarks>
public sealed class MessageMetrics : IExpiryObserver
{
    /// <summary>The most entities that metrics name. The rest share the name <see cref="OtherEntities"/>.</summary>
    internal const int MaxNamedEntities = 1_000;

    /// <summary>The tag value for all entities after the first <see cref="MaxNamedEntities"/>.</summary>
    /// <remarks>An entity cannot have this name, because names start with a letter or a digit.</remarks>
    public const string OtherEntities = "$other";

    // Names stay when their entity is deleted, so the limit also holds for a client that creates and deletes entities for ever.
    private readonly ConcurrentDictionary<string, EntityMetrics> _entities =
        new(concurrencyLevel: 1, capacity: 16, StringComparer.OrdinalIgnoreCase);

    private readonly Lock _addLock = new();
    private readonly EntityMetrics _others;
    private volatile bool _isFull;

    /// <summary>Creates the counters. They end with the meter, which belongs to the caller.</summary>
    public MessageMetrics(Meter meter)
    {
        ArgumentNullException.ThrowIfNull(meter);

        Received = meter.CreateCounter<long>(
            "route127.messages.received", "{message}", "Messages that clients sent and the server accepted.");
        Delivered = meter.CreateCounter<long>(
            "route127.messages.delivered", "{message}", "Messages that the server sent to clients. A message counts again for each delivery.");
        Settled = meter.CreateCounter<long>(
            "route127.messages.settled", "{message}", "Messages that clients settled.");
        Expired = meter.CreateCounter<long>(
            "route127.messages.expired", "{message}", "Messages whose time-to-live ended, also when they are dead-lettered.");
        Rejected = meter.CreateCounter<long>(
            "route127.messages.rejected", "{message}", "Messages that clients sent and the server refused.");
        _others = new EntityMetrics(this, OtherEntities);
    }

    internal Counter<long> Received { get; }

    internal Counter<long> Delivered { get; }

    internal Counter<long> Settled { get; }

    internal Counter<long> Expired { get; }

    internal Counter<long> Rejected { get; }

    /// <inheritdoc/>
    public void OnExpired(string entityPath, int count)
    {
        if (Expired.Enabled)
        {
            Find(entityPath).OnExpired(count);
        }
    }

    /// <summary>Returns the value of the tag <c>entity</c> for a path. A subqueue has the name of the entity that it belongs to.</summary>
    public string GetEntityName(string path) => Find(path).Name;

    /// <summary>Returns the counters of an entity. A subqueue shares those of the entity that it belongs to.</summary>
    internal EntityMetrics Find(string path)
    {
        ArgumentNullException.ThrowIfNull(path);

        // No segment of an entity name starts with a dollar sign, so this only finds a subqueue.
        var end = path.IndexOf("/$", StringComparison.Ordinal);
        var name = end < 0 ? path : path.AsSpan(0, end);
        var lookup = _entities.GetAlternateLookup<ReadOnlySpan<char>>();
        if (lookup.TryGetValue(name, out var found))
        {
            return found;
        }

        if (_isFull)
        {
            return _others;
        }

        lock (_addLock)
        {
            if (lookup.TryGetValue(name, out found))
            {
                return found;
            }

            if (_isFull)
            {
                return _others;
            }

            found = new EntityMetrics(this, name.ToString());
            _entities[found.Name] = found;
            _isFull = _entities.Count >= MaxNamedEntities;

            return found;
        }
    }
}

/// <summary>The counters of one entity, or of all entities without a name of their own.</summary>
internal sealed class EntityMetrics(MessageMetrics metrics, string name) : ILinkObserver
{
    // Created once, so that counting does not allocate.
    private readonly KeyValuePair<string, object?> _entity = new("entity", name);

    /// <summary>The value of the tag <c>entity</c>.</summary>
    public string Name { get; } = name;

    /// <inheritdoc/>
    public bool CountsDeliveries => metrics.Delivered.Enabled;

    /// <inheritdoc/>
    public void OnDelivered(int count)
    {
        if (metrics.Delivered.Enabled)
        {
            metrics.Delivered.Add(count, _entity);
        }
    }

    /// <inheritdoc/>
    public void OnRefused(MessageRefusal reason) =>
        OnRejected(reason == MessageRefusal.Memory ? BrokerErrorCode.ServerBusy : BrokerErrorCode.MessageSizeExceeded, 1);

    /// <summary>Counts messages that the broker accepted. Duplicates count, because their sender gets the same answer.</summary>
    public void OnReceived(int count)
    {
        if (metrics.Received.Enabled)
        {
            metrics.Received.Add(count, _entity);
        }
    }

    /// <summary>Counts messages that were refused.</summary>
    public void OnRejected(BrokerErrorCode code, int count)
    {
        if (metrics.Rejected.Enabled)
        {
            metrics.Rejected.Add(count, _entity, new("reason", GetReason(code)));
        }
    }

    /// <summary>Counts messages whose time-to-live ended.</summary>
    public void OnExpired(int count)
    {
        if (metrics.Expired.Enabled)
        {
            metrics.Expired.Add(count, _entity);
        }
    }

    /// <summary>Counts messages that a client settled in one way.</summary>
    public void OnSettled(SettlementKind kind, int count)
    {
        if (metrics.Settled.Enabled)
        {
            metrics.Settled.Add(count, _entity, new("outcome", GetOutcome(kind)));
        }
    }

    private static string GetReason(BrokerErrorCode code) => code switch
    {
        BrokerErrorCode.ServerBusy => "server_busy",
        BrokerErrorCode.QuotaExceeded => "entity_full",
        BrokerErrorCode.MessageSizeExceeded => "message_too_large",
        BrokerErrorCode.NotSupported => "not_supported",
        _ => "other",
    };

    private static string GetOutcome(SettlementKind kind) => kind switch
    {
        SettlementKind.Complete => "complete",
        SettlementKind.Abandon => "abandon",
        SettlementKind.Defer => "defer",
        SettlementKind.DeadLetter => "deadletter",
        SettlementKind.Release => "release",
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, null),
    };
}
