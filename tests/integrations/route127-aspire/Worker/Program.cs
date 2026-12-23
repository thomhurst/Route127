// Uses the standard client package of Aspire, without extra settings. Answers each order.
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var builder = Host.CreateApplicationBuilder(args);
builder.AddAzureServiceBusClient("messaging");
using var host = builder.Build();
await host.StartAsync();

var administration = new ServiceBusAdministrationClient(builder.Configuration.GetConnectionString("administration"));
var lockDuration = (await administration.GetQueueAsync("orders")).Value.LockDuration;

var client = host.Services.GetRequiredService<ServiceBusClient>();
await using var processor = client.CreateProcessor("orders");
await using var sender = client.CreateSender("replies");
processor.ProcessMessageAsync += arguments =>
    sender.SendMessageAsync(new ServiceBusMessage($"{arguments.Message.Body}, locked for {lockDuration}"), arguments.CancellationToken);
processor.ProcessErrorAsync += arguments =>
{
    Console.Error.WriteLine(arguments.Exception);

    return Task.CompletedTask;
};
await processor.StartProcessingAsync();
await host.WaitForShutdownAsync();
