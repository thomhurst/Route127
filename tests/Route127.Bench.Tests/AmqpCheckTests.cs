using System.Net;
using System.Net.Sockets;
using Amqp.Framing;
using Amqp.Types;
using Azure.Messaging.ServiceBus;
using Route127.Bench.Common;
using Route127.Bench.Footprint;
using Route127.Bench.SampleServer;

namespace Route127.Bench.Tests;

/// <summary>A missing feature gives null readings. A server that has the feature and fails must end the run.</summary>
public class AmqpCheckTests
{
    [Test]
    public async Task A_server_with_the_queue_lacks_nothing()
    {
        var port = Docker.FindFreePort();
        using var server = new FakeServiceBus("127.0.0.1", port);

        await Assert.That(await CheckAsync(port)).IsNull();
    }

    [Test]
    public async Task A_missing_queue_is_a_missing_feature()
    {
        var port = Docker.FindFreePort();
        using var server = new FakeServiceBus("127.0.0.1", port);

        await Assert.That(await CheckAsync(port, "another-queue")).Contains("the queue another-queue");
    }

    [Test]
    public async Task A_port_that_nothing_listens_on_is_a_missing_feature() =>
        await Assert.That(await CheckAsync(Docker.FindFreePort())).StartsWith("Needs AMQP");

    [Test]
    public async Task A_server_that_closes_the_connection_is_a_missing_feature()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var closed = Task.Run(async () => (await listener.AcceptTcpClientAsync()).Dispose());

        await Assert.That(await CheckAsync(((IPEndPoint)listener.LocalEndpoint).Port)).StartsWith("Needs AMQP");
        await closed;
    }

    [Test]
    public async Task A_server_that_denies_access_ends_the_run()
    {
        var port = Docker.FindFreePort();
        using var server = new FakeServiceBus("127.0.0.1", port, new Error(new Symbol("amqp:unauthorized-access")));

        await Assert.That(() => CheckAsync(port)).Throws<UnauthorizedAccessException>();
    }

    [Test]
    public async Task A_busy_server_ends_the_run()
    {
        var port = Docker.FindFreePort();
        using var server = new FakeServiceBus("127.0.0.1", port, new Error(new Symbol("com.microsoft:server-busy")));

        var exception = await Assert.That(() => CheckAsync(port)).Throws<ServiceBusException>();
        await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.ServiceBusy);
    }

    private static Task<string?> CheckAsync(int port, string queue = FakeServiceBus.Queue) =>
        AmqpCheck.FindMissingFeatureAsync("127.0.0.1", port, queue, CancellationToken.None);
}
