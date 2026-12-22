using System.Runtime.CompilerServices;
using Route127.Amqp;

namespace Route127.Azure.Protocol.RequestResponse;

/// <summary>Identifies the links of one AMQP session to one node.</summary>
internal readonly struct LinkGroupKey(object sessionKey, string entityPath) : IEquatable<LinkGroupKey>
{
    private readonly object _sessionKey = sessionKey;
    private readonly string _entityPath = entityPath;

    public bool Equals(LinkGroupKey other) =>
        ReferenceEquals(_sessionKey, other._sessionKey)
        && string.Equals(_entityPath, other._entityPath, StringComparison.OrdinalIgnoreCase);

    public override bool Equals(object? obj) => obj is LinkGroupKey other && Equals(other);

    public override int GetHashCode() => HashCode.Combine(
        RuntimeHelpers.GetHashCode(_sessionKey), _entityPath.GetHashCode(StringComparison.OrdinalIgnoreCase));
}

/// <summary>The links of one AMQP session to one node.</summary>
internal sealed class LinkGroup(LinkGroupKey key)
{
    private readonly Lock _lock = new();
    private readonly List<ResponseLink> _responseLinks = [];

    public LinkGroupKey Key { get; } = key;

    /// <summary>The number of open links in both directions. Guarded by the lock of the node.</summary>
    public int LinkCount { get; set; }

    public void Add(ResponseLink link)
    {
        lock (_lock)
        {
            _responseLinks.Add(link);
        }
    }

    public void Remove(ResponseLink link)
    {
        lock (_lock)
        {
            _responseLinks.Remove(link);
        }
    }

    /// <summary>
    /// Finds the link for a response: by target address, then by link name, then the most recently opened one. If several
    /// match, the most recently opened one wins, because an older one can be left over.
    /// </summary>
    public ResponseLink? Find(AmqpOptionalBytes replyTo)
    {
        lock (_lock)
        {
            ResponseLink? sameName = null;
            for (var i = _responseLinks.Count - 1; replyTo.HasValue && i >= 0; i--)
            {
                var link = _responseLinks[i];
                if (link.PeerAddress is { } address && replyTo.Value.SequenceEqual(address))
                {
                    return link;
                }

                if (sameName is null && replyTo.Value.SequenceEqual(link.Name))
                {
                    sameName = link;
                }
            }

            return sameName ?? (_responseLinks.Count > 0 ? _responseLinks[^1] : null);
        }
    }
}
