using System.Net;
using Azure.Messaging.ServiceBus;

namespace Route127.Azure.Conformance.Harness;

/// <summary>
/// A client that reaches the server through its own <see cref="FaultProxy"/>. No other test uses its connections, so a test
/// can break them.
/// </summary>
public sealed class ProxiedClient : IAsyncDisposable
{
    private static int _count;

    private readonly Func<DateTimeOffset, CancellationToken, Task<string>> _getLogSince;
    private readonly DateTimeOffset _start = DateTimeOffset.UtcNow;
    private readonly long _idleTimeout;

    internal ProxiedClient(DnsEndPoint server, ServiceBusClientOptions options, Func<DateTimeOffset, CancellationToken, Task<string>> getLogSince)
    {
        _getLogSince = getLogSince;

        // The server logs the idle timeout that a client announces, which is half of this option. The default option is a
        // minute. A different number of milliseconds for each client tells its connections apart from those of other tests.
        _idleTimeout = 30_000 + Interlocked.Increment(ref _count);
        options.ConnectionIdleTimeout = TimeSpan.FromMilliseconds(2 * _idleTimeout);

        Proxy = new FaultProxy(server);
        Client = new ServiceBusClient(Route127Container.CreateConnectionString(Proxy.EndPoint), options);
    }

    public FaultProxy Proxy { get; }

    public ServiceBusClient Client { get; }

    /// <summary>Waits until the client has connected again after a fault.</summary>
    /// <param name="previous">The value of <see cref="FaultProxy.AcceptedConnections"/> before the fault.</param>
    /// <param name="cancellationToken">The token of the test.</param>
    public Task WaitForReconnectAsync(int previous, CancellationToken cancellationToken) => Eventually.AssertAsync(
        _ => Task.FromResult(Proxy.AcceptedConnections), count => count > previous, TimeSpan.FromSeconds(60), cancellationToken);

    /// <summary>
    /// Closes the client, and then waits until the server holds none of its connections. The proxy stays, because closing it
    /// would end a connection that the server has forgotten.
    /// </summary>
    public async Task AssertServerHoldsNoConnectionAsync(CancellationToken cancellationToken)
    {
        await Client.DisposeAsync();
        await AssertServerDropsConnectionsAsync(TimeSpan.FromSeconds(30), cancellationToken);
    }

    /// <summary>
    /// Waits until the server holds no connection of the client, without closing the client. For a client that the server can
    /// no longer reach.
    /// </summary>
    public async Task AssertServerDropsConnectionsAsync(TimeSpan deadline, CancellationToken cancellationToken)
    {
        // A connection that was cut before the open frame could belong to any test, so all of them have to end. Later ones
        // cannot be from this client.
        var unopened = (await ReadConnectionsAsync(cancellationToken))
            .Where(connection => connection.IdleTimeout is null).Select(connection => connection.Id).ToHashSet();
        var connections = await Eventually.AssertAsync(
            ReadOwnConnectionsAsync, own => own.All(connection => !connection.IsHeld), deadline, cancellationToken);

        // Otherwise a change of the log text would make this pass without a check.
        await Assert.That(connections.Any(connection => connection.IdleTimeout == _idleTimeout)).IsTrue()
            .Because("the debug log of the server must show the connections of this client");

        async Task<IReadOnlyList<LoggedConnection>> ReadOwnConnectionsAsync(CancellationToken token) =>
        [
            .. (await ReadConnectionsAsync(token)).Where(connection =>
                connection.IdleTimeout == _idleTimeout || (connection.IdleTimeout is null && unopened.Contains(connection.Id))),
        ];
    }

    public async ValueTask DisposeAsync()
    {
        // The proxy goes first. A client behind a black hole would wait for an answer to its close frame.
        await Proxy.DisposeAsync();
        await Client.DisposeAsync();
    }

    private async Task<IReadOnlyList<LoggedConnection>> ReadConnectionsAsync(CancellationToken cancellationToken) =>
        ServerLog.ReadConnections(await _getLogSince(_start, cancellationToken));
}
