using Microsoft.AspNetCore.Connections;
using Microsoft.Extensions.Logging;

namespace Route127.Azure;

/// <summary>Receives AMQP connections. It closes each one, because it does not run the AMQP engine yet.</summary>
internal sealed partial class AmqpConnectionHandler(ILogger<AmqpConnectionHandler> logger) : ConnectionHandler
{
    // Kestrel closes the connection when this method returns.
    public override Task OnConnectedAsync(ConnectionContext connection)
    {
        LogConnectionClosed(connection.ConnectionId);
        return Task.CompletedTask;
    }

    [LoggerMessage(EventId = 1, Level = LogLevel.Debug, Message = "Closed connection {ConnectionId}: AMQP is not implemented yet.")]
    private partial void LogConnectionClosed(string connectionId);
}
