using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Azure;

namespace Route127.Azure.ContainerPackageConsumer.Examples;

/// <summary>The administration example of docs/aspire.md. It is only compiled, because tests/integrations starts the containers. <see cref="DocumentationTests"/> compares its region with the page.</summary>
internal static class AppHostAdministration
{
    public static void Add(IDistributedApplicationBuilder builder, IResourceBuilder<AzureServiceBusResource> messaging)
    {
        builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
            #region example
            .WithEnvironment("ConnectionStrings__administration", messaging.GetAdministrationConnectionString())
            #endregion
            .WithReference(messaging);
    }
}
