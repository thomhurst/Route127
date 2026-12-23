#region example
using System.Text.Json.Nodes;
#endregion
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

namespace Route127.Azure.ContainerPackageConsumer.Examples;

/// <summary>The SQL filter example of the Aspire package. It is only compiled, because tests/integrations starts the containers. <see cref="DocumentationTests"/> compares its regions with the README and the documentation.</summary>
internal static class AppHostSqlFilter
{
    public static void Configure(IResourceBuilder<Route127ServiceBusEmulatorResource> container)
    {
        #region example
        container.WithConfiguration(document =>
            document["UserConfig"]!["Namespaces"]![0]!["Topics"]![0]!["Subscriptions"]![0]!["Rules"]![0]!["Properties"]!["SqlFilter"] =
                new JsonObject { ["SqlExpression"] = "priority > 5" });
        #endregion
    }
}
