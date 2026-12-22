using Microsoft.Extensions.Logging;
using Route127.Amqp.Server;
using Route127.Azure.Protocol.Cbs;
using Route127.Azure.Protocol.Errors;

namespace Route127.Azure.Protocol;

/// <summary>Connects each link to the node that its address names.</summary>
public sealed class ServiceBusLinkResolver : ILinkEndpointResolver
{
    private readonly ILinkNode[] _nodes;

    /// <summary>Creates a resolver for the links of one server.</summary>
    /// <param name="connectionClock">The clock for the expiry of tokens. Never the broker clock.</param>
    /// <param name="loggerFactory">Creates the loggers. They never receive a token.</param>
    public ServiceBusLinkResolver(TimeProvider connectionClock, ILoggerFactory loggerFactory)
        : this(connectionClock, loggerFactory, [])
    {
    }

    /// <summary>Creates a resolver with further nodes, which are asked in their order.</summary>
    internal ServiceBusLinkResolver(TimeProvider connectionClock, ILoggerFactory loggerFactory, ReadOnlySpan<ILinkNode> furtherNodes)
    {
        ArgumentNullException.ThrowIfNull(connectionClock);
        ArgumentNullException.ThrowIfNull(loggerFactory);

        _nodes = [new CbsNode(connectionClock, loggerFactory.CreateLogger<CbsNode>()), .. furtherNodes];
    }

    /// <inheritdoc/>
    public ValueTask<LinkAttachResult> AttachAsync(AttachContext context, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(context);

        foreach (var node in _nodes)
        {
            if (node.TryAttach(context, ct, out var result))
            {
                return result;
            }
        }

        return new(new LinkAttachResult
        {
            Refusal = new AmqpErrorInfo(ErrorConditions.NotFound, "No node has the address of the link."),
        });
    }
}
