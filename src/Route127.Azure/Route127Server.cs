using System.Globalization;

namespace Route127.Azure;

/// <summary>A running emulator of Azure Service Bus. All its messages and entities are lost when it stops.</summary>
public sealed class Route127Server : IAsyncDisposable
{
    private readonly EmulatorServer _server;

    internal Route127Server(EmulatorServer server)
    {
        _server = server;
        ConnectionString = GetConnectionString(server.AmqpPort);
        AdministrationConnectionString = GetConnectionString(server.HttpPort);
    }

    /// <summary>The connection string for <c>ServiceBusClient</c>.</summary>
    public string ConnectionString { get; }

    /// <summary>The connection string for <c>ServiceBusAdministrationClient</c>.</summary>
    public string AdministrationConnectionString { get; }

    /// <summary>The port for AMQP, also when the operating system chose it.</summary>
    public int AmqpPort => _server.AmqpPort;

    /// <summary>The port for the management API and <c>/health</c>, also when the operating system chose it.</summary>
    public int HttpPort => _server.HttpPort;

    /// <summary>The server behind the public API. Visible for tests.</summary>
    internal EmulatorServer Emulator => _server;

    /// <summary>
    /// Closes all connections, releases the ports and stops all timers, without waiting for clients. It can be called twice.
    /// </summary>
    public ValueTask DisposeAsync() => _server.DisposeAsync();

    // The address and not "localhost", because the server listens only on IPv4, and another process can have the same port on IPv6.
    // The key is the literal text that Microsoft documents for its emulator. The server accepts every key.
    private static string GetConnectionString(int port) =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
}
