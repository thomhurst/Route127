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
        // Docker kills a server that ignores the signal, which gives exit code 137. The time only stops a server that hangs.
        await DockerAsync(["stop", "-t", "60", id], ct);
        Console.WriteLine($"stopped in {Stopwatch.GetElapsedTime(started).TotalMilliseconds:0} ms");
        var exitCode = (await DockerAsync(["inspect", "-f", "{{.State.ExitCode}}", id], ct)).Trim();
        if (exitCode != "0")
        {
            Assert.Fail($"The server stopped with exit code {exitCode}:\n{await DockerAsync(["logs", id], ct)}");
        }

        await app.StopAsync(ct);
    }

    /// <summary>Runs a Docker command, and returns its output and errors.</summary>
    private static async Task<string> DockerAsync(string[] arguments, CancellationToken ct)
    {
        using var docker = Process.Start(new ProcessStartInfo("docker", arguments) { RedirectStandardOutput = true, RedirectStandardError = true })!;
        var output = docker.StandardOutput.ReadToEndAsync(ct);
        var error = docker.StandardError.ReadToEndAsync(ct);
        await docker.WaitForExitAsync(ct);
        var text = await output + await error;
        await Assert.That(docker.ExitCode).IsEqualTo(0).Because(text);
        return text;
    }

    private static async Task ExpectOneMessageAsync(ServiceBusReceiver receiver, string body, CancellationToken ct)
    {
        await using (receiver)
        {
            // Only ends a run that hangs. Shorter than the limit of the test, so that the assertion can say what is missing.
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromMinutes(5), ct);
            await Assert.That(message?.Body.ToString()).IsEqualTo(body);
            await receiver.CompleteMessageAsync(message, ct);
            await Assert.That(await receiver.PeekMessageAsync(cancellationToken: ct)).IsNull();
        }
    }
}
