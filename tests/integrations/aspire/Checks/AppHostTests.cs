using System.Diagnostics;
using Aspire.Hosting;
using Aspire.Hosting.Testing;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;

namespace Route127.Integrations.Aspire;

/// <summary>Starts the application model of ../AppHost. This downloads and starts SQL Server.</summary>
[Category("SqlServer")]
public sealed class AppHostTests
{
    [Test]
    [Timeout(600_000)]
    public async Task Service_Bus_integration_works(CancellationToken ct)
    {
        var builder = await DistributedApplicationTestingBuilder.CreateAsync<Projects.Route127_Integrations_AppHost>(ct);
        await using var app = await builder.BuildAsync(ct);
        var started = Stopwatch.GetTimestamp();
        await app.StartAsync(ct);
        var healthy = await app.ResourceNotifications.WaitForResourceHealthyAsync("messaging", ct);
        Console.WriteLine($"ready in {Stopwatch.GetElapsedTime(started).TotalMilliseconds:0} ms, with SQL Server");

        var connectionString = await app.GetConnectionStringAsync("messaging", ct);
        await using var client = new ServiceBusClient(connectionString);
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("hello"), ct);
        await ExpectOneMessageAsync(client.CreateReceiver("orders"), "hello", ct);

        // The rule that Aspire wrote into Config.json lets only one of these through.
        await using var topic = client.CreateSender("events");
        await topic.SendMessageAsync(new ServiceBusMessage("no") { Subject = "other" }, ct);
        await topic.SendMessageAsync(new ServiceBusMessage("yes") { Subject = "important" }, ct);
        await ExpectOneMessageAsync(client.CreateReceiver("events", "audit"), "yes", ct);

        var http = app.GetEndpoint("messaging", "emulatorhealth");
        var administration = new ServiceBusAdministrationClient(
            $"Endpoint=sb://{http.Authority};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
        await Assert.That((await administration.GetQueueAsync("invoices", ct)).Value.LockDuration).IsEqualTo(TimeSpan.FromSeconds(30.5));
        await administration.CreateQueueAsync("created", ct);
        await administration.DeleteQueueAsync("created", ct);
        await Assert.That((await administration.QueueExistsAsync("created", ct)).Value).IsFalse();

        // Docker stops the server, because Aspire takes seconds to report that a container has stopped.
        var id = (string)healthy.Snapshot.Properties.Single(property => property.Name == "container.id").Value!;
        started = Stopwatch.GetTimestamp();
        using var docker = Process.Start("docker", ["stop", id]);
        await docker.WaitForExitAsync(ct);
        var elapsed = Stopwatch.GetElapsedTime(started);
        Console.WriteLine($"stopped in {elapsed.TotalMilliseconds:0} ms");
        await Assert.That(docker.ExitCode).IsEqualTo(0);
        await Assert.That(elapsed).IsLessThan(TimeSpan.FromSeconds(2));

        await app.StopAsync(ct);
    }

    private static async Task ExpectOneMessageAsync(ServiceBusReceiver receiver, string body, CancellationToken ct)
    {
        await using (receiver)
        {
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(20), ct);
            await Assert.That(message?.Body.ToString()).IsEqualTo(body);
            await receiver.CompleteMessageAsync(message, ct);
            await Assert.That(await receiver.PeekMessageAsync(cancellationToken: ct)).IsNull();
        }
    }
}
