using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;

namespace Route127.Azure.Protocol;

/// <summary>Refuses the links of a feature that does not exist yet. The feature replaces it with a node of its own.</summary>
/// <param name="matches">Whether a link belongs to the feature.</param>
/// <param name="reason">The text for the client.</param>
/// <param name="connectionClock">The clock for the time in the error.</param>
internal sealed class UnsupportedNode(Func<AttachContext, bool> matches, string reason, TimeProvider connectionClock) : ILinkNode
{
    /// <inheritdoc/>
    public bool TryAttach(AttachContext context, CancellationToken ct, out ValueTask<LinkAttachResult> result)
    {
        if (!matches(context))
        {
            result = default;
            return false;
        }

        var error = ErrorMapper.Map(new BrokerError(BrokerErrorCode.NotSupported, reason), default, connectionClock.GetUtcNow());
        result = new(new LinkAttachResult { Refusal = error.Error });
        return true;
    }
}
