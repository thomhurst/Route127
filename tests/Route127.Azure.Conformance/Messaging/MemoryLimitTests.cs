using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>
/// What a client sees when the memory budget of the server is used, or when a queue is full. No SDK test does this.
/// </summary>
/// <remarks>Each test has its own container, and one after the other, because they need much memory and CPU time.</remarks>
[Category("Container")]
[NotInParallel("Memory")]
[Timeout(HangLimit)]
public sealed class MemoryLimitTests
{
    private const string QueueName = "queue";
    private const int Megabyte = 1024 * 1024;
    private const string PremiumProperties = """{"MaxMessageSizeInKilobytes": 102400, "LockDuration": "PT5M"}""";

    /// <summary>The size of the messages that are sent in batches of <see cref="SmallBatch"/>.</summary>
    private const int SmallMessage = 1024;

    private const int SmallBatch = 100;

    /// <summary>In milliseconds. Only for a test that hangs: the slowest one sends for a minute, and then receives.</summary>
    private const int HangLimit = 10 * 60_000;

    /// <summary>How long one receive call waits. No result depends on it.</summary>
    private static readonly TimeSpan ReceiveWait = TimeSpan.FromSeconds(5);

    // The reasons: https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpExceptionHelper.cs#L129-L132
    // Unconfirmed: the service has no counterpart to the memory budget of Route127.
    [Test]
    [Category("Unconfirmed")]
    public async Task Used_budget_refuses_sends_as_busy_until_messages_are_received(CancellationToken ct)
    {
        const int Senders = 8;
        await using var container = await StartAsync(memoryMegabytes: 512, budgetMegabytes: 8, ct, logLevel: "Debug");
        var accepted = new ConcurrentBag<string>();
        await using (var client = CreateClient(container))
        {
            var refusal = await SendUntilRefusedAsync(client, SmallMessage, accepted, ct, Senders);
            await Assert.That(refusal.Reason).IsEqualTo(ServiceBusFailureReason.ServiceBusy);
            await Assert.That(refusal.IsTransient).IsTrue();
        }

        var administration = new ServiceBusAdministrationClient(
            container.AdministrationConnectionString, new ServiceBusAdministrationClientOptions { Retry = { MaxRetries = 0 } });
        var creation = await Assert.That(async () => await administration.CreateQueueAsync("new", ct)).Throws<ServiceBusException>();
        await Assert.That(creation!.Reason).IsEqualTo(ServiceBusFailureReason.ServiceBusy);

        // A new client, because the SDK makes one that was refused wait 10 seconds before each later attempt.
        await using var second = CreateClient(container);
        await using (var receiver = second.CreateReceiver(QueueName))
        {
            var first = await receiver.ReceiveMessageAsync(cancellationToken: ct);
            await receiver.RenewMessageLockAsync(first, ct);
            await receiver.CompleteMessageAsync(first, ct);
            await Assert.That(accepted).Contains(first.MessageId);
            var rest = await DrainAsync(container, second, ct);
            await AssertReceivedAsync(container, accepted, [.. rest, first.MessageId], refusals: Senders, ct);
        }

        await using var sender = second.CreateSender(QueueName);
        await sender.SendMessageAsync(new ServiceBusMessage("after") { MessageId = "after" }, ct);
        await Assert.That(await DrainAsync(container, second, ct)).IsEquivalentTo(["after"]);
    }

    // The reason: https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpExceptionHelper.cs#L164-L167
    // The smallest queue has 1 GB: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas
    [Test]
    public async Task Full_queue_refuses_messages_because_of_its_quota(CancellationToken ct)
    {
        await using var container = await StartAsync(memoryMegabytes: 2048, budgetMegabytes: 1280, ct);
        await using var client = CreateClient(container);
        var accepted = new ConcurrentBag<string>();

        var refusal = await SendUntilRefusedAsync(client, size: 250 * 1024, accepted, ct);

        await Assert.That(refusal.Reason).IsEqualTo(ServiceBusFailureReason.QuotaExceeded);
        await Assert.That(refusal.IsTransient).IsFalse();
        // Counted by the server, because the SDK can report a refused message as sent. AssertReceivedAsync has the details.
        var administration = new ServiceBusAdministrationClient(container.AdministrationConnectionString);
        var stored = (await administration.GetQueueRuntimePropertiesAsync(QueueName, ct)).Value.TotalMessageCount;
        await Assert.That(stored * 250 * 1024).IsBetween(1000L * Megabyte, 1024L * Megabyte);
        await Assert.That((long)accepted.Count).IsGreaterThanOrEqualTo(stored);

        await using var receiver = client.CreateReceiver(QueueName);
        await receiver.CompleteMessageAsync(await receiver.ReceiveMessageAsync(cancellationToken: ct), ct);
        await using var sender = client.CreateSender(QueueName);
        await sender.SendMessageAsync(new ServiceBusMessage("fits again"), ct);
    }

    /// <summary>With the default budget, which is 153 MB. The second message comes when the first is garbage.</summary>
    [Test]
    public async Task Container_with_512_MB_accepts_and_delivers_messages_of_100_MB(CancellationToken ct)
    {
        await using var container = await StartAsync(memoryMegabytes: 512, budgetMegabytes: null, ct, isPremium: true);
        await using var client = CreateClient(container, HangingTest.ClientLimit);
        await using var sender = client.CreateSender(QueueName);
        await using var receiver = client.CreateReceiver(QueueName);
        var body = new byte[(100 * Megabyte) - 1024];
        for (var i = 0; i < 5; i++)
        {
            Random.Shared.NextBytes(body);
            await sender.SendMessageAsync(new ServiceBusMessage(body), ct);
            var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);
            await Assert.That(message.Body.ToMemory().Span.SequenceEqual(body)).IsTrue();
            await receiver.CompleteMessageAsync(message, ct);
        }
    }

    // Unconfirmed: the service has no counterpart to the memory budget of Route127.
    [Test]
    [Category("Unconfirmed")]
    public async Task Smaller_container_refuses_a_message_of_100_MB_and_goes_on(CancellationToken ct)
    {
        await using var container = await StartAsync(memoryMegabytes: 256, budgetMegabytes: null, ct, isPremium: true);
        await using var client = CreateClient(container, HangingTest.ClientLimit);
        await using var sender = client.CreateSender(QueueName);
        for (var i = 0; i < 5; i++)
        {
            var refused = await Assert.That(async () => await sender.SendMessageAsync(new ServiceBusMessage(new byte[100 * 1_000_000]), ct))
                .Throws<ServiceBusException>();
            await Assert.That(refused!.Reason).IsEqualTo(ServiceBusFailureReason.MessageSizeExceeded);
            await Assert.That(refused.Message).Contains("the whole memory budget");
        }

        await sender.SendMessageAsync(new ServiceBusMessage("fits"), ct);
        await using var receiver = client.CreateReceiver(QueueName);
        await Assert.That((await receiver.ReceiveMessageAsync(cancellationToken: ct)).Body.ToString()).IsEqualTo("fits");
    }

    [Test]
    public async Task Small_container_survives_a_minute_of_sending_without_a_receiver(CancellationToken ct)
    {
        const int Senders = 8;
        await using var container = await StartAsync(memoryMegabytes: 256, budgetMegabytes: null, ct, logLevel: "Debug");
        var accepted = new ConcurrentBag<string>();
        var refusals = 0;
        var elapsed = Stopwatch.StartNew();
        using var http = new HttpClient { BaseAddress = container.HttpBaseAddress };

        await Task.WhenAll([.. Enumerable.Range(0, Senders).Select(_ => Task.Run(FloodAsync, ct)), CheckHealthAsync()]);

        await Assert.That(refusals).IsPositive();
        TestContext.Current!.Output.WriteLine($"{accepted.Count} messages accepted, {refusals} sends refused");
        await using var client = CreateClient(container);
        var received = await DrainAsync(container, client, ct);
        await AssertReceivedAsync(container, accepted, received, refusals, ct);

        async Task FloodAsync()
        {
            await using var sending = CreateClient(container);
            while (elapsed.Elapsed < TimeSpan.FromMinutes(1))
            {
                // A new sender after each refusal does not wait as long as the SDK would. It is the client that behaves worst.
                var refusal = await SendUntilRefusedAsync(sending, SmallMessage, accepted, ct, senders: 1);
                await Assert.That(refusal.Reason).IsEqualTo(ServiceBusFailureReason.ServiceBusy);
                Interlocked.Increment(ref refusals);
            }
        }

        async Task CheckHealthAsync()
        {
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
            while (elapsed.Elapsed < TimeSpan.FromMinutes(1) && await timer.WaitForNextTickAsync(ct))
            {
                using var response = await http.GetAsync("/health", ct);
                response.EnsureSuccessStatusCode();
            }
        }
    }

    /// <summary>OpenSSL needs memory outside the .NET heap for each connection, which the budget does not count.</summary>
    /// <remarks>Not with more memory, because the port forwarding of Docker can stop at about 1,000 connections.</remarks>
    [Test]
    public async Task Most_tls_connections_fit_beside_a_full_budget(CancellationToken ct)
    {
        // The default for 256 MB. Default_limit_depends_on_the_memory_outside_the_heap has the same number.
        const int ExpectedConnections = 512;
        const int Senders = 8;
        const int RefusalsPerSender = 100;
        await using var container = await StartAsync(memoryMegabytes: 256, budgetMegabytes: null, ct, logLevel: "Debug", tls: true);
        var accepted = new ConcurrentBag<string>();
        var connections = new ConcurrentBag<SslStream>();
        try
        {
            await Task.WhenAll(Enumerable.Range(0, 16).Select(_ => Task.Run(OpenUntilRefusedAsync, ct)));
            await Assert.That(connections.Count).IsEqualTo(ExpectedConnections);

            // Refused messages are garbage, which fills the heap to its limit.
            await Task.WhenAll(Enumerable.Range(0, Senders).Select(_ => Task.Run(FloodAsync, ct)));

            await using var client = CreateClient(container);
            var received = await DrainAsync(container, client, ct);
            await AssertReceivedAsync(container, accepted, received, Senders * RefusalsPerSender, ct);
        }
        finally
        {
            foreach (var connection in connections)
            {
                await connection.DisposeAsync();
            }
        }

        async Task OpenUntilRefusedAsync()
        {
            while (await TryOpenTlsAsync(container, ct) is { } connection)
            {
                connections.Add(connection);
            }
        }

        async Task FloodAsync()
        {
            await using var sending = CreateClient(container);
            for (var i = 0; i < RefusalsPerSender; i++)
            {
                var refusal = await SendUntilRefusedAsync(sending, SmallMessage, accepted, ct, senders: 1);
                await Assert.That(refusal.Reason).IsEqualTo(ServiceBusFailureReason.ServiceBusy);
            }
        }
    }

    /// <summary>
    /// Opens a connection and exchanges the first AMQP header, so that OpenSSL has a buffer for each direction. Returns null when the
    /// server closes the connection instead of doing the handshake.
    /// </summary>
    private static async Task<SslStream?> TryOpenTlsAsync(Route127Container container, CancellationToken ct)
    {
        byte[] header = [.. "AMQP"u8, 3, 1, 0, 0];
        var tcp = new TcpClient();
        try
        {
            await tcp.ConnectAsync(container.TlsEndPoint.Host, container.TlsEndPoint.Port, ct);
            var stream = new SslStream(tcp.GetStream());
            await stream.AuthenticateAsClientAsync(
                new SslClientAuthenticationOptions { TargetHost = "localhost", RemoteCertificateValidationCallback = (_, _, _, _) => true }, ct);
            await stream.WriteAsync(header, ct);
            await stream.ReadExactlyAsync(new byte[header.Length], ct);

            return stream;
        }
        catch (Exception exception) when (exception is IOException or SocketException or AuthenticationException)
        {
            tcp.Dispose();
            return null;
        }
    }

    private static async Task<Route127Container> StartAsync(
        int memoryMegabytes, int? budgetMegabytes, CancellationToken ct, string logLevel = "Information", bool tls = false,
        bool isPremium = false) =>
        await Route127Container.StartAsync(
            new()
            {
                ConfigJson = $$$"""{"UserConfig": {"Namespaces": [{"Name": "sbemulatorns", "Queues": [{"Name": "{{{QueueName}}}", "Properties": {{{(isPremium ? PremiumProperties : "{}")}}}}]}]}}""",
                MemoryLimitInBytes = (long)memoryMegabytes * Megabyte,
                PublishTlsPort = tls,
                Environment = new Dictionary<string, string>
                {
                    ["ROUTE127_LOG_LEVEL"] = logLevel,

                    // Empty is the same as not set.
                    ["ROUTE127_MEMORY_BUDGET_MB"] = $"{budgetMegabytes}",
                    ["ROUTE127_TLS_SELF_SIGNED"] = tls ? "true" : "",
                    ["ROUTE127_TIER"] = isPremium ? "Premium" : "",
                },
            },
            ct);

    /// <param name="container">The server.</param>
    /// <param name="tryTimeout">30 seconds by default. A test with large messages does not let the client give up first.</param>
    private static ServiceBusClient CreateClient(Route127Container container, TimeSpan? tryTimeout = null) => new(
        container.ConnectionString,
        new ServiceBusClientOptions { RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = tryTimeout ?? TimeSpan.FromSeconds(30) } });

    /// <summary>
    /// Sends until each sender was refused once, and returns one of the refusals. The ids of accepted messages go to
    /// <paramref name="accepted"/>.
    /// </summary>
    private static async Task<ServiceBusException> SendUntilRefusedAsync(
        ServiceBusClient client, int size, ConcurrentBag<string> accepted, CancellationToken ct, int senders = 8)
    {
        var body = new byte[size];
        var refusals = await Task.WhenAll(Enumerable.Range(0, senders).Select(_ => Task.Run(SendAsync, ct)));

        return refusals[0];

        async Task<ServiceBusException> SendAsync()
        {
            await using var sender = client.CreateSender(QueueName);
            while (true)
            {
                // Several small messages at a time, in one batch that is accepted or refused as a whole.
                var messages = new ServiceBusMessage[size == SmallMessage ? SmallBatch : 1];
                for (var i = 0; i < messages.Length; i++)
                {
                    messages[i] = new ServiceBusMessage(body) { MessageId = Guid.NewGuid().ToString() };
                }

                try
                {
                    await sender.SendMessagesAsync(messages, ct);
                }
                catch (ServiceBusException exception)
                {
                    return exception;
                }

                foreach (var message in messages)
                {
                    accepted.Add(message.MessageId);
                }
            }
        }
    }

    /// <summary>Checks that each accepted message was received once, and nothing else.</summary>
    /// <remarks>
    /// Once or twice in 20,000 refusals, a send succeeds for the client although the server refused it. After its last frame, the
    /// SDK reports a settled delivery as accepted, which overwrites a refusal that arrived before that:
    /// https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/AmqpLink.cs#L706-L710
    /// So the log of the server has to show one more refusal for each batch that is missing.
    /// </remarks>
    private static async Task AssertReceivedAsync(
        Route127Container container, IReadOnlyCollection<string> accepted, IReadOnlyList<string> received, int refusals, CancellationToken ct)
    {
        var log = await container.GetLogAsync(cancellationToken: ct);
        // The second text is for a batch of several frames that had no room while it arrived.
        var refusedByServer = log.Split('\n').Count(line =>
            line.Contains("refused a message for queue with com.microsoft:server-busy")
            || line.Contains("was refused with com.microsoft:server-busy"));
        var missing = accepted.Except(received).Count();
        var unexpected = received.Except(accepted).Count();
        await Assert.That((received.Count, missing, unexpected))
            .IsEqualTo((accepted.Count - missing, (refusedByServer - refusals) * SmallBatch, 0));
    }

    /// <summary>Receives and removes everything, and returns the ids.</summary>
    /// <remarks>
    /// The server says when the queue is empty, because a pause of the machine can make any receive call return nothing. It counts a
    /// message until the client has received and completed it, so none is still on its way at the end. A message that the server lost is
    /// not in the count, so nothing waits for it.
    /// </remarks>
    private static async Task<IReadOnlyList<string>> DrainAsync(Route127Container container, ServiceBusClient client, CancellationToken ct)
    {
        var administration = new ServiceBusAdministrationClient(container.AdministrationConnectionString);
        await using var receiver = client.CreateReceiver(QueueName);
        var ids = new List<string>();
        while ((await administration.GetQueueRuntimePropertiesAsync(QueueName, ct)).Value.ActiveMessageCount > 0)
        {
            var messages = await receiver.ReceiveMessagesAsync(1000, ReceiveWait, ct);
            var completed = await Task.WhenAll(messages.Select(message => TryCompleteAsync(receiver, message, ct)));
            ids.AddRange(messages.Where((_, i) => completed[i]).Select(message => message.MessageId));
        }

        return ids;
    }

    /// <summary>Returns false when the lock expired during a pause. The message is then in the queue again.</summary>
    private static async Task<bool> TryCompleteAsync(ServiceBusReceiver receiver, ServiceBusReceivedMessage message, CancellationToken ct)
    {
        try
        {
            await receiver.CompleteMessageAsync(message, ct);
            return true;
        }
        catch (ServiceBusException exception) when (exception.Reason == ServiceBusFailureReason.MessageLockLost)
        {
            return false;
        }
    }
}
