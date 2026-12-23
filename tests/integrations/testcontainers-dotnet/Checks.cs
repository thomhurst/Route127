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
        // Only ends a run that hangs.
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromMinutes(5), ct);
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
    /// <remarks>
    /// Docker stops the server, because Testcontainers for .NET kills it after about 3 seconds, which a busy machine can need.
    /// Docker kills a server that ignores the signal, which gives exit code 137. The time only stops a server that hangs.
    /// </remarks>
    public static async Task StopAsync(IContainer container, CancellationToken ct)
    {
        var id = container.Id;
        var started = Stopwatch.GetTimestamp();
        await DockerAsync(["stop", "-t", "60", id], ct);
        Console.WriteLine($"stopped in {Stopwatch.GetElapsedTime(started).TotalMilliseconds:0} ms");
        var exitCode = (await DockerAsync(["inspect", "-f", "{{.State.ExitCode}}", id], ct)).Trim();
        if (exitCode != "0")
        {
            Assert.Fail($"The server stopped with exit code {exitCode}:\n{await DockerAsync(["logs", id], ct)}");
        }

        await container.DisposeAsync();
        await Assert.That(await DockerAsync(["ps", "-aq", "--filter", $"id={id}"], ct)).IsEmpty();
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
}
