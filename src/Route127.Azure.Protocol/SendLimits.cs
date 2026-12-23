using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>What a client can send to an entity, over a link or in a request.</summary>
internal static class SendLimits
{
    /// <summary>Returns the size limit in bytes of one message, or the reason why clients cannot send to the entity.</summary>
    public static BrokerError GetMaxMessageSize(INamespaceManager namespaceManager, IMessageEntity entity, out long maxBytes)
    {
        maxBytes = 0;

        // Messages enter a subqueue only when the broker moves them, and a subscription only through its topic.
        if (entity.Kind is not (EntityKind.Queue or EntityKind.Topic))
        {
            return new BrokerError(BrokerErrorCode.NotAllowed, "Messages cannot be sent to a subscription or a subqueue.");
        }

        var maxMessageSize = entity.Kind == EntityKind.Queue
            ? namespaceManager.GetQueue(entity.Path)?.MaxMessageSizeInKilobytes
            : namespaceManager.GetTopic(entity.Path)?.MaxMessageSizeInKilobytes;
        if (maxMessageSize is not { } kilobytes)
        {
            // Every description has a limit, so the entity was deleted after it was found.
            return new BrokerError(BrokerErrorCode.EntityNotFound);
        }

        maxBytes = kilobytes * 1024;
        return default;
    }
}
