using Aspire.Hosting;

namespace Route127.Azure.ContainerPackageConsumer.Examples;

/// <summary>The options example of the Aspire package. It is only compiled, because tests/integrations starts the containers. <see cref="DocumentationTests"/> compares its regions with the README and the documentation.</summary>
internal static class AppHostOptions
{
    public static void Add(IDistributedApplicationBuilder builder)
    {
        #region example
        builder.AddAzureServiceBus("messaging").RunAsRoute127(container => container
            .WithConfigurationFile("Config.json")
            .WithEnvironment("ROUTE127_LOG_LEVEL", "Debug"));
        #endregion
    }
}
