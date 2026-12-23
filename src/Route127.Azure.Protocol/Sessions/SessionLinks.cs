using System.Text;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Management;

namespace Route127.Azure.Protocol.Sessions;

/// <summary>The open links of all connections that receive from a session.</summary>
/// <remarks>Thread-safe. Its lock is held only for a lookup or a change, and no other lock is taken meanwhile.</remarks>
internal sealed class SessionLinks : ISessionLinkFinder
{
    private readonly Lock _lock = new();

    // A name is unique only in one AMQP session. Java uses the session id as the name, so one connection can have the name
    // several times, for different entities or for a link whose session is lost and its successor. Links in different AMQP
    // sessions can also share a name and have different sessions of the entity. The latest link is the last one.
    private readonly Dictionary<Key, List<SessionLink>> _links = [];

    /// <summary>The number of different names, for tests.</summary>
    internal int Count
    {
        get { lock (_lock) { return _links.Count; } }
    }

    /// <summary>Adds a link that has locked a session. The caller ends it with <see cref="SessionLink.End"/>.</summary>
    public SessionLink Add(AttachContext context, IMessageEntity entity, ISessionLock sessionLock)
    {
        var key = new Key(context.Connection, entity.Path, context.Name);
        var link = new SessionLink(this, key, sessionLock);
        lock (_lock)
        {
            if (!_links.TryGetValue(key, out var links))
            {
                links = new List<SessionLink>(1);
                _links.Add(key, links);
            }

            links.Add(link);
        }

        return link;
    }

    /// <inheritdoc/>
    public ISessionLock? Find(ConnectionInfo connection, IMessageEntity entity, ReadOnlySpan<byte> linkName, string sessionId)
    {
        var key = new Key(connection, entity.Path, Encoding.UTF8.GetString(linkName));
        lock (_lock)
        {
            if (!_links.TryGetValue(key, out var links))
            {
                return null;
            }

            // Also a lock that has ended, so that the request is answered with session-lock-lost.
            for (var i = links.Count - 1; i >= 0; i--)
            {
                if (string.Equals(links[i].Lock.SessionId, sessionId, StringComparison.Ordinal))
                {
                    return links[i].Lock;
                }
            }

            return links[^1].Lock;
        }
    }

    private void Remove(SessionLink link)
    {
        lock (_lock)
        {
            if (_links.TryGetValue(link.Key, out var links) && links.Remove(link) && links.Count == 0)
            {
                _links.Remove(link.Key);
            }
        }
    }

    internal readonly record struct Key(ConnectionInfo Connection, string EntityPath, string Name);

    /// <summary>One link and the session that it has locked.</summary>
    internal sealed class SessionLink(SessionLinks owner, Key key, ISessionLock sessionLock)
    {
        /// <summary>What a request has to name to find the link.</summary>
        public Key Key { get; } = key;

        /// <summary>The lock of the session. It can have ended before the link.</summary>
        public ISessionLock Lock { get; } = sessionLock;

        /// <summary>Forgets the link and releases its session. Called once, without an entity or outbox lock.</summary>
        public void End()
        {
            owner.Remove(this);
            Lock.Release();
        }
    }
}
