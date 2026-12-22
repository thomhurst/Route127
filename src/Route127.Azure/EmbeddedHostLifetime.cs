using Microsoft.Extensions.Hosting;

namespace Route127.Azure;

/// <summary>
/// Replaces the console lifetime of the generic host, which would take over the process signals of the application that
/// runs this library. Only the caller decides when the server stops.
/// </summary>
internal sealed class EmbeddedHostLifetime : IHostLifetime
{
    public Task WaitForStartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
