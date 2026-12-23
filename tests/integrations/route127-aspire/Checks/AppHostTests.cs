using System.Diagnostics;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Testing;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Route127.Integrations.Aspire;

/// <summary>Starts the application of ../AppHost.</summary>
public sealed class AppHostTests
{
    // Only stops a test that hangs.
    private const int HangLimit = 600_000;

    [Test]
    [Timeout(HangLimit)]
    public async Task Worker_answers_and_entities_have_their_options(CancellationToken ct)
    {
        var builder = await DistributedApplicationTestingBuilder.CreateAsync<Projects.Route127_Integrations_Route127AppHost>(ct);
        await Assert.That(string.Join(' ', builder.Resources.Where(resource => resource.IsContainer()).Select(resource => resource.Name)))
            .IsEqualTo("messaging");

        await using var app = await builder.BuildAsync(ct);
        var started = Stopwatch.GetTimestamp();
        await app.StartAsync(ct);
        await app.ResourceNotifications.WaitForResourceAsync("worker", KnownResourceStates.Running, ct);
        Console.WriteLine($"ready in {Stopwatch.GetElapsedTime(started).TotalMilliseconds:0} ms");

        // The worker waited for the server.
        await Assert.That(app.ResourceNotifications.TryGetCurrentState("messaging", out var messaging)).IsTrue();
        await Assert.That(messaging!.Snapshot.HealthStatus).IsEqualTo(HealthStatus.Healthy);

        await using var client = new ServiceBusClient(await app.GetConnectionStringAsync("messaging", ct));
        await client.CreateSender("orders").SendMessageAsync(new ServiceBusMessage("hello"), ct);
        await ExpectOneMessageAsync(client.CreateReceiver("replies"), "hello, locked for 00:01:00", ct);

        var topic = client.CreateSender("events");
        await topic.SendMessageAsync(new ServiceBusMessage("neither") { Subject = "other", ApplicationProperties = { ["priority"] = 1 } }, ct);
        await topic.SendMessageAsync(new ServiceBusMessage("important") { Subject = "important" }, ct);
        await topic.SendMessageAsync(new ServiceBusMessage("urgent") { ApplicationProperties = { ["priority"] = 9 } }, ct);
        await ExpectOneMessageAsync(client.CreateReceiver("events", "important"), "important", ct);
        await ExpectOneMessageAsync(client.CreateReceiver("events", "urgent"), "urgent", ct);

        var http = app.GetEndpoint("messaging", "emulatorhealth");
        var administration = new ServiceBusAdministrationClient(
            $"Endpoint=sb://{http.Authority};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
        var invoices = (await administration.GetQueueAsync("invoices", ct)).Value;
        await Assert.That(invoices.LockDuration).IsEqualTo(TimeSpan.FromSeconds(30.5));
        await Assert.That(invoices.MaxDeliveryCount).IsEqualTo(7);
        await Assert.That(invoices.RequiresSession).IsTrue();
        await Assert.That(invoices.RequiresDuplicateDetection).IsTrue();
        await Assert.That(invoices.DefaultMessageTimeToLive).IsEqualTo(TimeSpan.FromMinutes(30));
        await Assert.That(invoices.ForwardDeadLetteredMessagesTo).EndsWith("replies");

        await app.StopAsync(ct);
    }

    [Test]
    [Timeout(HangLimit)]
    public async Task Starts_with_a_configuration_file(CancellationToken ct)
    {
        await using var builder = await CreateBuilderAsync(ct);
        await using var app = await builder.BuildAsync(ct);
        await app.StartAsync(ct);
        await app.ResourceNotifications.WaitForResourceHealthyAsync("messaging", ct);

        await using var client = new ServiceBusClient(await app.GetConnectionStringAsync("messaging", ct));
        await client.CreateSender("orders").SendMessageAsync(new ServiceBusMessage("hello"), ct);
        await ExpectOneMessageAsync(client.CreateReceiver("orders"), "hello", ct);

        await app.StopAsync(ct);
    }

    [Test]
    [Timeout(HangLimit)]
    public async Task Does_not_start_with_a_file_and_entities_in_code(CancellationToken ct)
    {
        await using var builder = await CreateBuilderAsync(ct, "--queue=invoices");
        await using var app = await builder.BuildAsync(ct);

        // Aspire wraps the exception.
        var exception = await Assert.That(async () => await app.StartAsync(ct)).Throws<Exception>();

        await Assert.That(exception!.Message).Contains("'invoices' is declared in code");
    }

    private static Task<IDistributedApplicationTestingBuilder> CreateBuilderAsync(CancellationToken ct, params string[] arguments) =>
        DistributedApplicationTestingBuilder.CreateAsync<Projects.Route127_Integrations_Route127AppHost>(
            [$"--configuration-file={Path.Combine(AppContext.BaseDirectory, "Config.json")}", .. arguments], ct);

    private static async Task ExpectOneMessageAsync(ServiceBusReceiver receiver, string body, CancellationToken ct)
    {
        await using (receiver)
        {
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromMinutes(2), ct);
            await Assert.That(message?.Body.ToString()).IsEqualTo(body);
            await receiver.CompleteMessageAsync(message, ct);
            await Assert.That(await receiver.PeekMessageAsync(cancellationToken: ct)).IsNull();
        }
    }
}
