using System.Collections.Concurrent;
using Azure.Messaging.ServiceBus;
using Route127.Azure.Broker;

namespace Route127.Azure.Tests;

/// <summary>Real clients that lose their connection at random moments.</summary>
[NotInParallel]
public class DisconnectTests
{
    private const int MessageCount = 200;
    private const int MinCuts = 6;

    private const string ConfigJson = """
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "sbemulatorns",
              "Queues": [{ "Name": "queue", "Properties": { "LockDuration": "PT5S", "MaxDeliveryCount": 2000 } }]
            }]
          }
        }
        """;

    [Test]
    [Arguments(ServiceBusTransportType.AmqpTcp, 1)]
    [Arguments(ServiceBusTransportType.AmqpTcp, 2)]
    [Arguments(ServiceBusTransportType.AmqpTcp, 3)]
    [Arguments(ServiceBusTransportType.AmqpWebSockets, 1)]
    [Arguments(ServiceBusTransportType.AmqpWebSockets, 2)]
    [Timeout(60_000)]
    public async Task Random_disconnects_lose_no_message_and_leave_no_consumer(
        ServiceBusTransportType transport, int seed, CancellationToken cancellationToken)
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigJson = ConfigJson }, cancellationToken);
        await using var proxy = new FaultyProxy(server.AmqpPort, seed, minBytes: 1_000, maxBytes: 20_000);
        var received = new ConcurrentDictionary<string, bool>();
        var expected = Enumerable.Range(0, MessageCount).Select(number => $"{number}").ToArray();

        // Each task has its own client, so that they lose their connections at different moments.
        var sends = Enumerable.Range(0, 2).Select(part =>
            SendAsync(proxy, transport, expected.Where((_, index) => index % 2 == part).ToArray(), cancellationToken));
        using var done = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var receives = Enumerable.Range(0, 3).Select(_ => ReceiveAsync(proxy.Port, transport, received, done.Token)).ToArray();

        await Task.WhenAll(sends);
        proxy.Heal();
        server.Broker.TryGetEntity("queue", out var entity);
        var queue = (MessageEntity)entity!;
        // Locked messages count too, so the queue is empty only after every message was completed.
        while (queue.Peek(0, sessionId: null, new OutgoingDelivery[1]).Value > 0)
        {
            await Task.Delay(50, cancellationToken);
        }

        await done.CancelAsync();
        await Task.WhenAll(receives);

        await Assert.That(received.Keys.Order()).IsEquivalentTo(expected.Order());
        await Assert.That(proxy.Cuts).IsGreaterThanOrEqualTo(MinCuts);

        await proxy.DisposeAsync();
        while (queue.ConsumerCount > 0 || server.Amqp.Resolver.ConnectionCount > 0)
        {
            await Task.Delay(20, cancellationToken);
        }
    }

    private static async Task SendAsync(
        FaultyProxy proxy, ServiceBusTransportType transport, string[] bodies, CancellationToken cancellationToken)
    {
        await using var client = CreateClient(proxy.Port, transport);
        var sender = client.CreateSender("queue");
        // How many bytes a message needs depends on the speed of the machine, and so does the number of cuts. More copies of the
        // messages keep the connections busy until there were enough.
        for (var index = 0; index < bodies.Length || proxy.Cuts < MinCuts; index++)
        {
            var body = bodies[index % bodies.Length];
            // A send that failed may have arrived. Sending it again can only add a copy.
            while (!await TryAsync(() => sender.SendMessageAsync(new ServiceBusMessage(body), cancellationToken)))
            {
                // TryAsync also hides the cancellation of the test.
                cancellationToken.ThrowIfCancellationRequested();
            }
        }
    }

    private static async Task ReceiveAsync(
        int port, ServiceBusTransportType transport, ConcurrentDictionary<string, bool> received, CancellationToken cancellationToken)
    {
        await using var client = CreateClient(port, transport);
        var receiver = client.CreateReceiver("queue", new ServiceBusReceiverOptions { PrefetchCount = 5 });
        while (!cancellationToken.IsCancellationRequested)
        {
            await TryAsync(async () =>
            {
                var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), cancellationToken);
                if (message is not null)
                {
                    // Before the completion, because that can succeed although its answer is lost.
                    received[message.Body.ToString()] = true;
                    await receiver.CompleteMessageAsync(message, CancellationToken.None);
                }
            });
        }
    }

    /// <summary>Returns whether the action succeeded. The connection was cut when it did not.</summary>
    private static async Task<bool> TryAsync(Func<Task> action)
    {
        try
        {
            await action();
            return true;
        }
        catch (Exception exception) when (exception is ServiceBusException or OperationCanceledException or TimeoutException)
        {
            return false;
        }
    }

    private static ServiceBusClient CreateClient(int port, ServiceBusTransportType transport) => new(
        $"Endpoint=sb://localhost:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
        new ServiceBusClientOptions
        {
            TransportType = transport,
            RetryOptions = new ServiceBusRetryOptions { TryTimeout = TimeSpan.FromSeconds(3), MaxRetries = 1, Delay = TimeSpan.FromMilliseconds(10) },
        });
}
