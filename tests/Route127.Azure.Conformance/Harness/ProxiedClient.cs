using System.Net;
using Azure.Messaging.ServiceBus;

namespace Route127.Azure.Conformance.Harness;

/// <summary>
/// A client that reaches the server through its own <see cref="FaultProxy"/>. No other test uses its connections, so a test
/// can break them.
/// </summary>
public sealed class ProxiedClient : IAsyncDisposable
{
    private readonly ClientConnections _connections;

    internal ProxiedClient(DnsEndPoint server, ServiceBusClientOptions options, Func<DateTimeOffset, CancellationToken, Task<string>> getLogSince)
    {
        _connections = new ClientConnections(options, getLogSince);
        Proxy = new FaultProxy(server);
        Client = new ServiceBusClient(ConnectionStrings.For(Proxy.EndPoint), options);
    }

    public FaultProxy Proxy { get; }

    public ServiceBusClient Client { get; }

    /// <summary>Waits until the client has connected again after a fault.</summary>
    /// <param name="previous">The value of <see cref="FaultProxy.AcceptedConnections"/> before the fault.</param>
    /// <param name="cancellationToken">The token of the test.</param>
    public Task WaitForReconnectAsync(int previous, CancellationToken cancellationToken) => Eventually.AssertAsync(
        _ => Task.FromResult(Proxy.AcceptedConnections), count => count > previous, cancellationToken);

    /// <summary>
    /// Closes the client, and then waits until the server holds none of its connections. The proxy stays, because closing it
    /// would end a connection that the server has forgotten.
    /// </summary>
    public async Task AssertServerHoldsNoConnectionAsync(CancellationToken cancellationToken)
    {
        await Client.DisposeAsync();
        await AssertServerDropsConnectionsAsync(cancellationToken);
    }

    /// <summary>
    /// Waits until the server holds no connection of the client, without closing the client. For a client that the server can
    /// no longer reach.
    /// </summary>
    /// <param name="cancellationToken">The token of the test.</param>
    /// <param name="isSilent">As for <see cref="ClientConnections.AssertEndedAsync"/>.</param>
    public Task AssertServerDropsConnectionsAsync(CancellationToken cancellationToken, bool isSilent = false) =>
        _connections.AssertEndedAsync(cancellationToken, isSilent);

    public async ValueTask DisposeAsync()
    {
        // The proxy goes first. A client behind a black hole would wait for an answer to its close frame.
        await Proxy.DisposeAsync();
        await Client.DisposeAsync();
    }
}
