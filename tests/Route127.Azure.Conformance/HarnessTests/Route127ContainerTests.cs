using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Docker.DotNet;
using Docker.DotNet.Models;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Configurations;
using DotNet.Testcontainers.Containers;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.HarnessTests;

[Category("Container")]
public sealed class Route127ContainerTests
{
    // The Route127 image has no shell or tools that could read a file.
    private const string ToolsImage = "busybox:1.37.0";

    [Test]
    public async Task It_starts_with_both_ports_and_the_documented_limits(CancellationToken ct)
    {
        await using var container = await Route127Container.StartAsync(cancellationToken: ct);

        using var http = new HttpClient { BaseAddress = container.HttpBaseAddress };
        using var health = await http.GetAsync("/health", ct);
        await Assert.That(health.StatusCode).IsEqualTo(HttpStatusCode.OK);

        var amqp = ServiceBusConnectionStringProperties.Parse(container.ConnectionString).Endpoint;
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(amqp.Host, amqp.Port, ct);
        await Assert.That(tcp.Connected).IsTrue();

        using var docker = Route127Image.CreateDockerClient();
        var host = (await docker.Containers.InspectContainerAsync(container.Id, ct)).HostConfig!;
        await Assert.That(host.ReadonlyRootfs).IsTrue();
        await Assert.That(host.Memory).IsEqualTo(512L * 1024 * 1024);
    }

    [Test]
    public async Task The_user_of_the_server_can_read_the_mounted_file(CancellationToken ct)
    {
        const string json = """{"UserConfig":{"Namespaces":[{"Name":"sbemulatorns","Queues":[{"Name":"queue"}]}]}}""";
        await using var server = await Route127Container.StartAsync(new() { ConfigJson = json }, ct);

        // Reads the mount of the server itself, as the user that the image sets.
        await using var reader = new ContainerBuilder(ToolsImage)
            .WithCommand("cat", Route127Container.ConfigPath)
            .WithCreateParameterModifier(parameters =>
            {
                parameters.User = "1654:1654";
                parameters.HostConfig!.VolumesFrom = [server.Id];
            })
            .WithWaitStrategy(Wait.ForUnixContainer().AddCustomWaitStrategy(new UntilExited(), wait => wait.WithMode(WaitStrategyMode.OneShot)))
            .Build();
        await reader.StartAsync(ct);
        var (output, error) = await reader.GetLogsAsync(timestampsEnabled: false, ct: ct);

        await Assert.That(error).IsEmpty();
        await Assert.That(output).IsEqualTo(json);
    }

    [Test]
    public async Task Dispose_removes_the_container_when_the_test_failed(CancellationToken ct)
    {
        Route127Container? container = null;
        await Assert.That(async () =>
        {
            await using var started = container = await Route127Container.StartAsync(cancellationToken: ct);
            throw new InvalidOperationException("the test failed");
        }).Throws<InvalidOperationException>().WithMessage("the test failed");

        using var docker = Route127Image.CreateDockerClient();
        await Assert.That(async () => await docker.Containers.InspectContainerAsync(container!.Id, ct)).Throws<DockerContainerNotFoundException>();
    }

    [Test]
    public async Task A_restart_starts_the_server_again_on_the_same_ports(CancellationToken ct)
    {
        await using var server = await Route127Container.StartAsync(new() { CanRestart = true }, ct);
        var amqp = server.AmqpEndPoint;
        var http = server.HttpBaseAddress;
        using var docker = Route127Image.CreateDockerClient();
        var before = (await docker.Containers.InspectContainerAsync(server.Id, ct)).State!.StartedAt;

        await server.RestartAsync(ct);

        var after = (await docker.Containers.InspectContainerAsync(server.Id, ct)).State!.StartedAt;
        await Assert.That(after).IsNotEqualTo(before);
        await Assert.That(server.AmqpEndPoint).IsEqualTo(amqp);
        await Assert.That(server.HttpBaseAddress).IsEqualTo(http);
        using var client = new HttpClient { BaseAddress = http };
        using var health = await client.GetAsync("/health", ct);
        await Assert.That(health.StatusCode).IsEqualTo(HttpStatusCode.OK);
    }

    [Test]
    public async Task A_restart_needs_the_option_that_keeps_the_ports(CancellationToken ct)
    {
        await using var server = await Route127Container.StartAsync(cancellationToken: ct);

        await Assert.That(async () => await server.RestartAsync(ct)).Throws<InvalidOperationException>().WithMessageContaining("CanRestart");
    }

    [Test]
    public async Task An_early_exit_fails_at_once_with_the_log(CancellationToken ct) =>
        await Assert.That(async () => await Route127Container.StartAsync(
                new() { Environment = new Dictionary<string, string> { ["EMULATOR_HTTP_PORT"] = "5672" } }, ct))
            .Throws<InvalidOperationException>()
            .WithMessageContaining("EMULATOR_HTTP_PORT must be a port from 1 to 65535 other than 5672");

    [Test]
    public async Task A_missing_image_gives_the_build_command(CancellationToken ct) =>
        await Assert.That(async () => await Route127Image.RequireAsync("route127-azure:does-not-exist", ct))
            .Throws<InvalidOperationException>()
            .WithMessageContaining("docker build -f docker/Dockerfile -t route127-azure:does-not-exist .");

    private sealed class UntilExited : IWaitUntil
    {
        public Task<bool> UntilAsync(IContainer container) => Task.FromResult(container.State == TestcontainersStates.Exited);
    }
}
