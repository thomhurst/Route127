using System.Diagnostics;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Management;

/// <summary>The subscription that a request about rules is for. <see cref="INamespaceManager"/> takes its two names.</summary>
/// <param name="Path">The path of the subscription.</param>
/// <param name="Topic">The name of the topic, which can contain <c>/</c>.</param>
/// <param name="Subscription">The name of the subscription.</param>
internal readonly record struct SubscriptionName(string Path, string Topic, string Subscription)
{
    /// <summary>Gets the names from an entity. Returns false with an error when it is not a subscription.</summary>
    public static bool TryGet(IMessageEntity entity, out SubscriptionName name, out BrokerError error)
    {
        name = default;
        if (entity.Kind != EntityKind.Subscription)
        {
            error = new BrokerError(BrokerErrorCode.NotAllowed, "Only a subscription has rules.");
            return false;
        }

        // The path is "<topic>/Subscriptions/<subscription>". Only the topic can contain more separators.
        var path = entity.Path.AsSpan();
        var end = path.LastIndexOf('/');
        var start = end > 0 ? path[..end].LastIndexOf('/') : -1;
        if (start < 0)
        {
            throw new UnreachableException("The path of a subscription does not name its topic.");
        }

        name = new SubscriptionName(entity.Path, path[..start].ToString(), path[(end + 1)..].ToString());
        error = default;
        return true;
    }

    /// <summary>Returns the path of a rule for the text of an error.</summary>
    public string GetRulePath(string rule) => $"{Path}/Rules/{rule}";
}
