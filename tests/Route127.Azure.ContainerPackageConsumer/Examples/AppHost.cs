using Aspire.Hosting;

namespace Route127.Azure.ContainerPackageConsumer.Examples;

/// <summary>The first example of the Aspire package. It is only compiled, because tests/integrations starts the containers. <see cref="DocumentationTests"/> compares its regions with the README and the documentation.</summary>
internal static class AppHost
{
    public static void Run(string[] args)
    {
        #region example
        var builder = DistributedApplication.CreateBuilder(args);

        var messaging = builder.AddAzureServiceBus("messaging").RunAsRoute127();

        messaging.AddServiceBusQueue("orders").WithProperties(queue => queue.MaxDeliveryCount = 5);
        messaging.AddServiceBusTopic("events").AddServiceBusSubscription("audit");

        builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
            .WithReference(messaging)
            .WaitFor(messaging);

        builder.Build().Run();
        #endregion
    }
}
