using Azure.Messaging.ServiceBus;

namespace Route127.Azure.Conformance.Harness;

/// <summary>
/// Finds the connections of one client in the debug log of the server, to wait until the server has ended them. The SDK can
/// finish closing a client before the server has read that.
/// </summary>
public sealed class ClientConnections
{
    private static int _count;

    private readonly Func<DateTimeOffset, CancellationToken, Task<string>> _getLogSince;
    private readonly DateTimeOffset _start = DateTimeOffset.UtcNow;
    private readonly long _idleTimeout;

    /// <summary>Create this before the client.</summary>
    /// <param name="options">The options of the client. This replaces their idle timeout.</param>
    /// <param name="getLogSince">Reads the debug log of the server since a moment.</param>
    internal ClientConnections(ServiceBusClientOptions options, Func<DateTimeOffset, CancellationToken, Task<string>> getLogSince)
    {
        _getLogSince = getLogSince;

        // The server logs the idle timeout that a client announces, which is half of this option. The default option is a
        // minute. A different number of milliseconds for each client tells its connections apart from those of other tests.
        _idleTimeout = 30_000 + Interlocked.Increment(ref _count);
        options.ConnectionIdleTimeout = TimeSpan.FromMilliseconds(2 * _idleTimeout);
    }

    /// <summary>
    /// Waits until the server holds no connection of the client. By then it has also ended their links, so the client gets no
    /// more messages. This does not close the client.
    /// </summary>
    /// <param name="cancellationToken">The token of the test.</param>
    /// <param name="isSilent">
    /// Whether the server can only give up a client that is silent. Otherwise it has to notice the end of each connection, and
    /// must not hold one until then.
    /// </param>
    public async Task AssertEndedAsync(CancellationToken cancellationToken, bool isSilent = false)
    {
        // A connection that was cut before the open frame could belong to any test, so all of them have to end. Later ones
        // cannot be from this client.
        var unopened = (await ReadConnectionsAsync(cancellationToken))
            .Where(connection => connection.IdleTimeout is null).Select(connection => connection.Id).ToHashSet();
        var connections = await Eventually.AssertAsync(
            ReadOwnConnectionsAsync, own => own.All(connection => !connection.IsHeld), cancellationToken);

        // Otherwise a change of the log text would make this pass without a check.
        await Assert.That(connections.Any(connection => connection.IdleTimeout == _idleTimeout)).IsTrue()
            .Because("the debug log of the server must show the connections of this client");
        await Assert.That(connections.Any(connection => connection.IdleTimeout == _idleTimeout && connection.WasSilent)).IsEqualTo(isSilent)
            .Because("the server gives up a silent connection after four minutes, also when it has missed the end of it");

        async Task<IReadOnlyList<LoggedConnection>> ReadOwnConnectionsAsync(CancellationToken token) =>
        [
            .. (await ReadConnectionsAsync(token)).Where(connection =>
                connection.IdleTimeout == _idleTimeout || (connection.IdleTimeout is null && unopened.Contains(connection.Id))),
        ];
    }

    private async Task<IReadOnlyList<LoggedConnection>> ReadConnectionsAsync(CancellationToken cancellationToken) =>
        ServerLog.ReadConnections(await _getLogSince(_start, cancellationToken));
}
