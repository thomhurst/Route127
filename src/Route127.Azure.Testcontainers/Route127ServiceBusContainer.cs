using DotNet.Testcontainers.Configurations;
using DotNet.Testcontainers.Containers;

namespace Route127.Azure.Testcontainers;

/// <summary>A container with Route127.Azure. Create it with <see cref="Route127ServiceBusBuilder"/>.</summary>
public sealed class Route127ServiceBusContainer : DockerContainer
{
    internal Route127ServiceBusContainer(IContainerConfiguration configuration)
        : base(configuration)
    {
    }

    /// <summary>Returns the connection string for <c>ServiceBusClient</c>. The container must be running.</summary>
    /// <returns>The connection string.</returns>
    public string GetConnectionString() => GetConnectionString(Route127ServiceBusBuilder.AmqpPort);

    /// <summary>Returns the connection string for <c>ServiceBusAdministrationClient</c>. The container must be running.</summary>
    /// <returns>The connection string.</returns>
    public string GetAdministrationConnectionString() => GetConnectionString(Route127ServiceBusBuilder.HttpPort);

    /// <inheritdoc />
    protected override async Task UnsafeStartAsync(CancellationToken ct = default)
    {
        try
        {
            await base.UnsafeStartAsync(ct).ConfigureAwait(false);
        }
        catch (TimeoutException exception) when (State == TestcontainersStates.Exited)
        {
            // Testcontainers first waits for the ports. A server that refuses its configuration exits before it has them, and
            // the exception then does not say why.
            var (stdout, stderr) = await GetLogsAsync(ct: ct).ConfigureAwait(false);
            var exitCode = await GetExitCodeAsync(ct).ConfigureAwait(false);

            throw new ContainerNotRunningException(Id, stdout, stderr, exitCode, exception);
        }
    }

    private string GetConnectionString(ushort port) =>
        $"Endpoint={new UriBuilder("sb", Hostname, GetMappedPublicPort(port))};SharedAccessKeyName=RootManageSharedAccessKey;"
            + "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
}
