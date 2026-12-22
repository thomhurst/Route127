using System.IO.Pipelines;

namespace Route127.Amqp.Server;

/// <summary>
/// Describes one connection. There is one instance per connection, so the object can also be the owner of a transaction.
/// Immutable, so any thread can read it.
/// </summary>
/// <param name="ConnectionId">Unique among the connections of one server.</param>
/// <param name="RemoteEndPoint">The address of the client, or null for a transport without one.</param>
/// <param name="IsTls">Whether the transport is encrypted.</param>
/// <param name="IsWebSocket">Whether the transport is a WebSocket.</param>
public sealed record ConnectionInfo(string ConnectionId, string? RemoteEndPoint, bool IsTls, bool IsWebSocket);

/// <summary>Runs AMQP connections. Implemented by the engine and called by the host that accepts transports.</summary>
/// <remarks>Thread-safe. Connections run at the same time and are independent of each other.</remarks>
public interface IAmqpConnectionHost
{
    /// <summary>
    /// Runs one connection. Completes when the connection has ended and every link has had its <c>OnDetached</c> call.
    /// </summary>
    /// <remarks>
    /// Called once per connection, on any thread. Must not block the caller. Never throws for mistakes of the client.
    /// </remarks>
    /// <param name="transport">The bytes from and to the client.</param>
    /// <param name="info">Describes the connection.</param>
    /// <param name="ct">Cancelled at shutdown. The engine then closes the connection.</param>
    Task RunAsync(IDuplexPipe transport, ConnectionInfo info, CancellationToken ct);
}
