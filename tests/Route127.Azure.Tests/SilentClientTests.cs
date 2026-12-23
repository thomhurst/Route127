using System.Net;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Time.Testing;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Tests;

/// <summary>A real client that the server can no longer hear, although its connection stays open.</summary>
[NotInParallel]
public class SilentClientTests
{
    private const string ConfigJson =
        """{ "UserConfig": { "Namespaces": [{ "Name": "sbemulatorns", "Queues": [{ "Name": "queue" }] }] } }""";

    // Twice the idle timeout that the server announces. ConnectionTests in Route127.Amqp.Server.Tests checks the exact moment.
    // https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#doc-doc-idle-time-out
    private static readonly TimeSpan SilenceLimit = TimeSpan.FromSeconds(240);

    [Test]
    public async Task Silent_client_loses_its_connection(CancellationToken cancellationToken)
    {
        var time = new FakeTimeProvider();
        await using var server = await EmulatorServer.StartAsync(
            new EmulatorServerOptions { ConfigJson = ConfigJson, ConnectionTime = time }, cancellationToken);
        await using var proxy = new FaultProxy(new DnsEndPoint("127.0.0.1", server.AmqpPort));

        // The real clock of the client must not end the connection first.
        var client = new ServiceBusClient(
            $"Endpoint=sb://localhost:{proxy.EndPoint.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions { ConnectionIdleTimeout = TimeSpan.FromHours(1) });
        try
        {
            await client.CreateSender("queue").SendMessageAsync(new ServiceBusMessage("body"), cancellationToken);
            proxy.BlackHole();
            await Assert.That(server.Amqp.ConnectionCount).IsEqualTo(1);

            // In steps, because the server may read the last bytes of the client after the clock has moved. After the limit, it
            // also waits a second for an answer to its close frame, which cannot arrive.
            var start = time.GetUtcNow();
            while (server.Amqp.ConnectionCount > 0)
            {
                time.Advance(TimeSpan.FromSeconds(1));
                await Task.Delay(1, cancellationToken);
            }

            await Assert.That(time.GetUtcNow() - start).IsGreaterThanOrEqualTo(SilenceLimit);
            await Assert.That(proxy.AcceptedConnections).IsEqualTo(1);
        }
        finally
        {
            // The proxy goes first. A client behind a black hole would wait for an answer to its close frame.
            await proxy.DisposeAsync();
            await client.DisposeAsync();
        }
    }
}
