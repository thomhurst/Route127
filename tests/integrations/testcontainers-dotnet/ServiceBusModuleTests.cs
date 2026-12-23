using Testcontainers.ServiceBus;

namespace Route127.Integrations.Testcontainers;

/// <summary>The Service Bus module with another image name. It always starts SQL Server, and accepts its licence.</summary>
/// <remarks>
/// See also
/// https://github.com/testcontainers/testcontainers-dotnet/blob/5896e96d011997a9278c90e0db245151d0ee6ff6/tests/Testcontainers.ServiceBus.Tests/ServiceBusContainerTest.cs
/// </remarks>
[Category("SqlServer")]
public sealed class ServiceBusModuleTests
{
    [Test]
    public async Task Service_Bus_module_works(CancellationToken ct)
    {
        // docs:start
        await using var container = new ServiceBusBuilder(Checks.Image)
            .WithAcceptLicenseAgreement(true)
            .WithConfig("Config.json")
            .Build();
        // docs:end
        await Checks.StartAsync(container, ct);

        await Checks.SendAndCompleteAsync(container.GetConnectionString(), ct);
        await Checks.CreateAndDeleteQueueAsync(container.GetHttpConnectionString(), ct);

        await Checks.StopAsync(container, ct);
    }
}
