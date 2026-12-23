using System.Diagnostics;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using DotNet.Testcontainers.Containers;

namespace Route127.Integrations.Testcontainers;

/// <summary>What every recipe must be able to do.</summary>
internal static class Checks
{
    public static string Image => Environment.GetEnvironmentVariable("ROUTE127_TEST_IMAGE") ?? "route127-azure:local";

    public static async Task StartAsync(IContainer container, CancellationToken ct)
    {
        var started = Stopwatch.GetTimestamp();
        await container.StartAsync(ct);
        Console.WriteLine($"ready in {Stopwatch.GetElapsedTime(started).TotalMilliseconds:0} ms");
    }

    public static async Task SendAndCompleteAsync(string connectionString, CancellationToken ct)
    {
        await using var client = new ServiceBusClient(connectionString);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        await sender.SendMessageAsync(new ServiceBusMessage("hello"), ct);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(20), ct);
        await Assert.That(message?.Body.ToString()).IsEqualTo("hello");
        await receiver.CompleteMessageAsync(message, ct);
        await Assert.That(await receiver.PeekMessageAsync(cancellationToken: ct)).IsNull();
    }

    public static async Task CreateAndDeleteQueueAsync(string connectionString, CancellationToken ct)
    {
        var client = new ServiceBusAdministrationClient(connectionString);
        await client.CreateQueueAsync("created", ct);
        await Assert.That((await client.QueueExistsAsync("created", ct)).Value).IsTrue();
        await client.DeleteQueueAsync("created", ct);
        await Assert.That((await client.QueueExistsAsync("created", ct)).Value).IsFalse();
    }

    /// <summary>Stops and removes the container. Testcontainers removes SQL Server a few seconds after the run.</summary>
    public static async Task StopAsync(IContainer container, CancellationToken ct)
    {
        var id = container.Id;
        var started = Stopwatch.GetTimestamp();
        await container.StopAsync(ct);
        var elapsed = Stopwatch.GetElapsedTime(started);
        Console.WriteLine($"stopped in {elapsed.TotalMilliseconds:0} ms");
        await Assert.That(await container.GetExitCodeAsync(ct)).IsEqualTo(0);
        await Assert.That(elapsed).IsLessThan(TimeSpan.FromSeconds(2));

        await container.DisposeAsync();
        using var docker = Process.Start(new ProcessStartInfo("docker", ["ps", "-aq", "--filter", $"id={id}"]) { RedirectStandardOutput = true })!;
        await Assert.That(await docker.StandardOutput.ReadToEndAsync(ct)).IsEmpty();
    }
}
