// Aspire's Service Bus integration with another image. It always starts SQL Server, and accepts its licence.
using Aspire.Hosting.Azure;

var builder = DistributedApplication.CreateBuilder(args);

var messaging = builder.AddAzureServiceBus("messaging").RunAsEmulator(emulator => emulator
    // Set both. WithImage alone keeps the registry mcr.microsoft.com, and the pull fails.
    .WithImageRegistry("ghcr.io")
    .WithImage("thomhurst/route127-azure", "local"));

messaging.AddServiceBusQueue("orders");
messaging.AddServiceBusQueue("invoices").WithProperties(queue => queue.LockDuration = TimeSpan.FromSeconds(30.5));
messaging.AddServiceBusTopic("events")
    .AddServiceBusSubscription("audit")
    .WithProperties(subscription => subscription.Rules.Add(new AzureServiceBusRule("important")
    {
        CorrelationFilter = new AzureServiceBusCorrelationFilter { Subject = "important" },
    }));

builder.Build().Run();
