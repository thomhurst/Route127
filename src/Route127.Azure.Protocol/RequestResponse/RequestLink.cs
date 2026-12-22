using Route127.Amqp.Server;

namespace Route127.Azure.Protocol.RequestResponse;

/// <summary>Receives the requests of one client link.</summary>
internal sealed class RequestLink(RequestResponseNode node, LinkGroup group, AttachContext context, string entityPath) : IIncomingLink
{
    public LinkGroup Group { get; } = group;

    public AttachContext Context { get; } = context;

    public string EntityPath { get; } = entityPath;

    /// <inheritdoc/>
    public void OnMessage(in IncomingDelivery delivery) => node.OnRequest(this, in delivery);

    /// <inheritdoc/>
    public void OnDetached() => node.Leave(Group, responseLink: null);
}
