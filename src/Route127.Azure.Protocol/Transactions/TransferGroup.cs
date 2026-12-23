using System.Runtime.CompilerServices;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Transactions;

/// <summary>An AMQP session in which a transaction can send to several entities, via the first one that it uses.</summary>
/// <remarks>
/// The client asks for it with the order of its links: the coordinator comes before every entity.
/// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpConnectionScope.cs#L251-L262
/// Only the read loop of the connection uses it, so it has no lock.
/// </remarks>
internal sealed class TransferGroup
{
    /// <summary>The queue or topic via which messages go. Null until there is a link to an entity, and then constant.</summary>
    public string? ViaPath { get; private set; }

    /// <summary>Uses the queue or topic of an entity, unless there is one already.</summary>
    public void Use(IMessageEntity entity) => ViaPath ??= entity.TransactionPath;

    /// <summary>Whether an entity is outside the queue or topic via which messages go.</summary>
    public bool IsOther(IMessageEntity entity) =>
        ViaPath is not null && !ViaPath.Equals(entity.TransactionPath, StringComparison.OrdinalIgnoreCase);
}

/// <summary>Finds the <see cref="TransferGroup"/> of an AMQP session.</summary>
/// <remarks>
/// Thread-safe. Each session is remembered from its first link until it ends, also while it has no links. Links to <c>$cbs</c> and
/// <c>$management</c>, and refused ones, do not count.
/// </remarks>
internal sealed class TransferGroups
{
    // Nobody tells when a session ends, and a session can outlive its links. The table does not keep the session in memory, and drops
    // the entry together with it.
    private readonly ConditionalWeakTable<object, TransferGroup> _sessions = [];

    // For every session whose first link was to an entity.
    private readonly TransferGroup _none = new();

    /// <summary>The number of sessions that are remembered, for tests.</summary>
    internal int Count => _sessions.Count();

    /// <summary>Returns the group, or null when the session is not one.</summary>
    /// <param name="sessionKey">The session, compared by reference.</param>
    public TransferGroup? Find(object sessionKey) =>
        _sessions.TryGetValue(sessionKey, out var group) && !ReferenceEquals(group, _none) ? group : null;

    /// <summary>Notes a link to the coordinator, which makes a group of a session without earlier links.</summary>
    public void OnCoordinatorLink(object sessionKey)
    {
        if (!_sessions.TryGetValue(sessionKey, out _))
        {
            _sessions.Add(sessionKey, new TransferGroup());
        }
    }

    /// <summary>Notes a link to an entity.</summary>
    public void OnEntityLink(object sessionKey, IMessageEntity entity)
    {
        if (!_sessions.TryGetValue(sessionKey, out var group))
        {
            _sessions.Add(sessionKey, _none);
        }
        else if (!ReferenceEquals(group, _none))
        {
            group.Use(entity);
        }
    }
}
