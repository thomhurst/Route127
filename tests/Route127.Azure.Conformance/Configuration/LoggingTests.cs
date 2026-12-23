using System.Globalization;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Configuration;

/// <summary>What the container logs, and what it must never log. Route127 has its own log, so there is no source for it.</summary>
[Category("Container")]
public sealed class LoggingTests
{
    private const int MessageCount = 1000;

    [Test]
    public async Task A_thousand_messages_add_no_lines_at_the_default_level(CancellationToken ct)
    {
        await using var container = await Route127Container.StartAsync(new() { Environment = CreateEnvironment("Information") }, ct);
        await new ServiceBusAdministrationClient(container.AdministrationConnectionString).CreateQueueAsync("orders", ct);
        await using var client = new ServiceBusClient(container.ConnectionString);
        await SendAndCompleteAsync(client, 1, "warm-up", ct);
        var before = await container.GetLogAsync(cancellationToken: ct);

        await SendAndCompleteAsync(client, MessageCount, "body", ct);

        // This line comes after everything that the messages could have logged.
        await new ServiceBusAdministrationClient(container.AdministrationConnectionString).CreateQueueAsync("marker", ct);
        var after = await WaitForLogAsync(container, "Created Queue marker.", ct);
        await Assert.That(before).Contains("Created Queue orders.");
        await Assert.That(CountLines(after)).IsEqualTo(CountLines(before) + 1);
    }

    [Test]
    public async Task Secrets_and_bodies_are_not_in_the_log_at_trace(CancellationToken ct)
    {
        const string Key = "KnownKeyForTheLogTest";
        const string Signature = "KnownSignatureForTheLogTest";
        const string Password = "KnownPasswordForTheLogTest";
        const string Body = "KnownBodyForTheLogTest";
        await using var container = await Route127Container.StartAsync(
            new() { Environment = CreateEnvironment("Trace", ("MSSQL_SA_PASSWORD", Password)) }, ct);

        var admin = new ServiceBusAdministrationClient(container.AdministrationConnectionString.Replace("SAS_KEY_VALUE", Key, StringComparison.Ordinal));
        await admin.CreateQueueAsync("orders", ct);
        await using (var withKey = new ServiceBusClient(container.ConnectionString.Replace("SAS_KEY_VALUE", Key, StringComparison.Ordinal)))
        {
            await SendAndCompleteAsync(withKey, 3, Body, ct);
        }

        var expiry = DateTimeOffset.UtcNow.AddHours(1).ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture);
        var token = $"SharedAccessSignature sr=sb%3A%2F%2Flocalhost%2F&sig={Signature}&se={expiry}&skn=RootManageSharedAccessKey";
        await using (var withToken = new ServiceBusClient(
            $"Endpoint=sb://{container.AmqpEndPoint.Host}:{container.AmqpEndPoint.Port};SharedAccessSignature={token};UseDevelopmentEmulator=true;"))
        {
            await SendAndCompleteAsync(withToken, 3, Body, ct);
        }

        await admin.CreateQueueAsync("marker", ct);
        var log = await WaitForLogAsync(container, "Created Queue marker.", ct);

        // Shows that the log has the events in which a secret could be.
        await Assert.That(log).Contains("accepted a token for");
        await Assert.That(log).Contains("the management API answered PUT /orders");
        await Assert.That(log).Contains(" of orders as Accepted.");
        foreach (var secret in new[] { Key, Signature, Password, Body, "sig=", "SharedAccessSignature" })
        {
            await Assert.That(log).DoesNotContain(secret);
        }
    }

    private static Dictionary<string, string> CreateEnvironment(string level, params ReadOnlySpan<(string Name, string Value)> others)
    {
        var environment = new Dictionary<string, string> { ["ROUTE127_LOG_LEVEL"] = level };
        foreach (var (name, value) in others)
        {
            environment[name] = value;
        }

        return environment;
    }

    private static async Task SendAndCompleteAsync(ServiceBusClient client, int count, string body, CancellationToken ct)
    {
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        for (var sent = 0; sent < count; sent += 100)
        {
            await sender.SendMessagesAsync(Enumerable.Range(sent, Math.Min(100, count - sent)).Select(_ => new ServiceBusMessage(body)), ct);
        }

        for (var completed = 0; completed < count;)
        {
            var messages = await receiver.ReceiveMessagesAsync(count - completed, TimeSpan.FromSeconds(30), ct);
            await Assert.That(messages).IsNotEmpty();
            await Task.WhenAll(messages.Select(message => receiver.CompleteMessageAsync(message, ct)));
            completed += messages.Count;
        }
    }

    /// <summary>Waits for a line, because the server writes its log in the background.</summary>
    private static async Task<string> WaitForLogAsync(Route127Container container, string text, CancellationToken ct)
    {
        while (true)
        {
            var log = await container.GetLogAsync(cancellationToken: ct);
            if (log.Contains(text, StringComparison.Ordinal))
            {
                return log;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50), ct);
        }
    }

    private static int CountLines(string log) => log.Count(character => character == '\n');
}
