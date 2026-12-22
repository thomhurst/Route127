using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Route127.Bench.Footprint;
using Route127.Bench.SampleServer;

namespace Route127.Bench.Tests;

/// <summary>A missing feature gives null readings. A server that has the feature and fails must end the run.</summary>
public class AmqpCheckTests
{
    [Test]
    public async Task A_server_with_the_queue_lacks_nothing()
    {
        using var server = FakeServiceBus.StartOnFreePort();

        await Assert.That(await CheckAsync(server.Port)).IsNull();
    }

    [Test]
    public async Task A_missing_queue_is_a_missing_feature()
    {
        using var server = FakeServiceBus.StartOnFreePort();

        await Assert.That(await CheckAsync(server.Port, "another-queue")).Contains("the queue another-queue");
    }

    [Test]
    public async Task A_port_that_nothing_listens_on_is_a_missing_feature()
    {
        // Keeps the port, so that no other process can listen on it, but does not listen.
        using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));

        await Assert.That(await CheckAsync(((IPEndPoint)socket.LocalEndPoint!).Port)).StartsWith("Needs AMQP");
    }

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
        using var server = FakeServiceBus.StartOnFreePort("amqp:unauthorized-access");

        await Assert.That(() => CheckAsync(server.Port)).Throws<UnauthorizedAccessException>();
    }

    [Test]
    public async Task A_busy_server_ends_the_run()
    {
        using var server = FakeServiceBus.StartOnFreePort("com.microsoft:server-busy");

        var exception = await Assert.That(() => CheckAsync(server.Port)).Throws<ServiceBusException>();
        await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.ServiceBusy);
    }

    private static Task<string?> CheckAsync(int port, string queue = FakeServiceBus.Queue) =>
        AmqpCheck.FindMissingFeatureAsync("127.0.0.1", port, queue, CancellationToken.None);
}
