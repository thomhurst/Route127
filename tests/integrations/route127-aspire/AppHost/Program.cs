// The package Route127.Azure.Aspire.Hosting. It starts no SQL Server.
using System.Text.Json.Nodes;
using Aspire.Hosting.Azure;

var builder = DistributedApplication.CreateBuilder(args);

// The check passes a file to try WithConfigurationFile, and a queue that is not allowed next to it.
var configurationFile = builder.Configuration["configuration-file"];

var messaging = builder.AddAzureServiceBus("messaging").RunAsRoute127(container =>
{
    // Only for this check, which tests an image that is not published. An application leaves this out.
    if (builder.Configuration["ROUTE127_TEST_IMAGE"] is { } image)
    {
        var separator = image.LastIndexOf(':');
        container.WithImageRegistry(null).WithImage(image[..separator], image[(separator + 1)..]);
    }

    if (configurationFile is not null)
    {
        container.WithConfigurationFile(configurationFile);

        return;
    }

    // Aspire has no property for a SQL expression.
    container.WithConfiguration(document =>
        document["UserConfig"]!["Namespaces"]![0]!["Topics"]![0]!["Subscriptions"]![1]!["Rules"]![0]!["Properties"]!["SqlFilter"] =
            new JsonObject { ["SqlExpression"] = "priority > 5" });
});

if (configurationFile is not null)
{
    if (builder.Configuration["queue"] is { } queue)
    {
        messaging.AddServiceBusQueue(queue);
    }

    builder.Build().Run();

    return;
}

messaging.AddServiceBusQueue("orders");
messaging.AddServiceBusQueue("replies");
messaging.AddServiceBusQueue("invoices").WithProperties(queue =>
{
    queue.LockDuration = TimeSpan.FromSeconds(30.5);
    queue.MaxDeliveryCount = 7;
    queue.RequiresSession = true;
    queue.RequiresDuplicateDetection = true;
    queue.DefaultMessageTimeToLive = TimeSpan.FromMinutes(30);
    queue.ForwardDeadLetteredMessagesTo = "replies";
});

var events = messaging.AddServiceBusTopic("events");
events.AddServiceBusSubscription("important").WithProperties(subscription => subscription.Rules.Add(new AzureServiceBusRule("important")
{
    CorrelationFilter = new AzureServiceBusCorrelationFilter { Subject = "important" },
}));
events.AddServiceBusSubscription("urgent").WithProperties(subscription =>
    subscription.Rules.Add(new AzureServiceBusRule("urgent") { FilterType = AzureServiceBusFilterType.SqlFilter }));

builder.AddDotnetProject("worker", "../Worker/Route127.Integrations.Worker.csproj")
    .WithReference(messaging)
    .WithEnvironment("ConnectionStrings__administration", messaging.GetAdministrationConnectionString())
    .WaitFor(messaging);

builder.Build().Run();
