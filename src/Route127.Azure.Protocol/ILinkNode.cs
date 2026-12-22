using Route127.Amqp.Server;

namespace Route127.Azure.Protocol;

/// <summary>Accepts links for the addresses that belong to it. <see cref="ServiceBusLinkResolver"/> asks each node in turn.</summary>
/// <remarks>Thread-safe. The rules of <see cref="ILinkEndpointResolver.AttachAsync"/> apply.</remarks>
internal interface ILinkNode
{
    /// <summary>Accepts or refuses a link, or leaves it to the next node.</summary>
    /// <param name="context">The request of the client.</param>
    /// <param name="ct">Cancelled when the link, its AMQP session or its connection ends.</param>
    /// <param name="result">The answer to the client. Not set when the method returns false.</param>
    /// <returns>False when the address does not belong to this node.</returns>
    bool TryAttach(AttachContext context, CancellationToken ct, out ValueTask<LinkAttachResult> result);
}
