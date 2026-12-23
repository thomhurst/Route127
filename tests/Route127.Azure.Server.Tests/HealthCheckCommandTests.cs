using System.Net;
using System.Net.Sockets;

namespace Route127.Azure.Server.Tests;

public class HealthCheckCommandTests
{
    [Test]
    public async Task Returns_0_when_the_server_is_ready()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());

        await Assert.That(await HealthCheckCommand.RunAsync(server.HttpPort, HealthCheckCommand.Timeout)).IsEqualTo(0);
    }

    [Test]
    public async Task Returns_1_for_a_503()
    {
        await using var server = await EmulatorServer.StartListenersAsync(new EmulatorServerOptions());

        await Assert.That(await HealthCheckCommand.RunAsync(server.HttpPort, HealthCheckCommand.Timeout)).IsEqualTo(1);
    }

    [Test]
    public async Task Returns_1_for_a_refused_connection()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();

        await Assert.That(await HealthCheckCommand.RunAsync(port, HealthCheckCommand.Timeout)).IsEqualTo(1);
    }

    [Test]
    public async Task Returns_1_when_the_server_never_replies()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;

        await Assert.That(await HealthCheckCommand.RunAsync(port, TimeSpan.FromMilliseconds(200))).IsEqualTo(1);
    }

    [Test]
    public async Task Returns_1_when_the_server_closes_the_connection_without_a_reply()
    {
        using var server = new TcpListener(IPAddress.Loopback, 0);
        server.Start();
        var check = HealthCheckCommand.RunAsync(((IPEndPoint)server.LocalEndpoint).Port, HealthCheckCommand.Timeout);

        (await server.AcceptTcpClientAsync()).Dispose();

        await Assert.That(await check).IsEqualTo(1);
    }
}
