using DotNet.Testcontainers.Builders;

namespace Route127.Integrations.Testcontainers;

/// <summary>The recommended recipe: a generic container, which starts nothing but Route127.Azure.</summary>
public sealed class WithoutSqlServerTests
{
    [Test]
    public async Task Generic_container_works(CancellationToken ct)
    {
        await using var container = new ContainerBuilder(Checks.Image)
            .WithPortBinding(5672, assignRandomHostPort: true)
            .WithPortBinding(5300, assignRandomHostPort: true)
            .WithResourceMapping(new FileInfo("Config.json"), new FileInfo("/ServiceBus_Emulator/ConfigFiles/Config.json"))
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(request => request.ForPort(5300).ForPath("/health")))
            .Build();
        await Checks.StartAsync(container, ct);

        await Checks.SendAndCompleteAsync(ConnectionString(5672), ct);
        await Checks.CreateAndDeleteQueueAsync(ConnectionString(5300), ct);

        await Checks.StopAsync(container, ct);

        string ConnectionString(int port) =>
            $"Endpoint=sb://{container.Hostname}:{container.GetMappedPublicPort(port)};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
    }
}
