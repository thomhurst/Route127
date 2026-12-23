using Microsoft.Extensions.Hosting;

namespace Route127.Azure.ContainerPackageConsumer.Examples;

/// <summary>The worker example of docs/aspire.md. It is only compiled, because tests/integrations starts the containers. <see cref="DocumentationTests"/> compares its region with the page.</summary>
internal static class WorkerClient
{
    public static void Add(IHostApplicationBuilder builder)
    {
        #region example
        builder.AddAzureServiceBusClient("messaging");
        #endregion
    }
}
