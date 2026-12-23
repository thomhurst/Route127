#region example
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Testcontainers;
#endregion

namespace Route127.Azure.ContainerPackageConsumer.Examples;

/// <summary>The example of the Testcontainers package. It is only compiled, because tests/integrations starts the containers. <see cref="DocumentationTests"/> compares its regions with the README and the documentation.</summary>
internal static class StartAContainer
{
    public static async Task Run()
    {
        #region example
        await using var serviceBus = new Route127ServiceBusBuilder()
            .WithConfig("Config.json")
            .Build();
        await serviceBus.StartAsync();

        await using var client = new ServiceBusClient(serviceBus.GetConnectionString());
        var admin = new ServiceBusAdministrationClient(serviceBus.GetAdministrationConnectionString());
        #endregion
    }
}
