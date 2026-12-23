namespace Route127.Azure;

/// <summary>Runs an emulator of Azure Service Bus inside this process.</summary>
public static class Route127Azure
{
    /// <summary>
    /// Starts a server on the loopback interface. When the task completes, all configured entities exist and clients can connect.
    /// When it fails, nothing keeps running.
    /// </summary>
    /// <remarks>Several servers can run in one process. They share nothing.</remarks>
    /// <param name="configure">Sets the options. Without it, the server has no entities and uses free ports.</param>
    /// <param name="cancellationToken">Stops the start. It has no effect on a server that has started.</param>
    /// <returns>The server. Dispose it to stop it.</returns>
    /// <exception cref="Route127ConfigurationException">An entity or <c>Config.json</c> is not valid.</exception>
    /// <exception cref="ArgumentException">Two options contradict each other, or an option is out of range.</exception>
    /// <exception cref="IOException">A port is in use.</exception>
    public static async Task<Route127Server> StartAsync(Action<Route127Options>? configure = null, CancellationToken cancellationToken = default)
    {
        var options = new Route127Options();
        configure?.Invoke(options);

        return new Route127Server(await EmulatorServer.StartAsync(options.ToServerOptions(), cancellationToken).ConfigureAwait(false));
    }
}
