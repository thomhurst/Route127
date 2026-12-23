using System.Text.Json;
using Route127.Bench.Common;

namespace Route127.Bench.Load;

/// <summary>
/// The reference setup: the server in a container with limits, and the client in a second container on the same Docker
/// network. The client does not take CPU time from the server's limit, and no traffic goes through a published port.
/// </summary>
internal static class ContainerSetup
{
    /// <summary>The exit code of the client container when the server lacks a feature.</summary>
    public const int UnsupportedExitCode = 3;

    private const string ServerHost = "route127";

    private const int AmqpPort = 5672;

    public static async Task<BenchResult> RunAsync(ServerContainer server, LoadOptions options, CancellationToken cancellationToken)
    {
        var name = Docker.NewName("server");
        var client = Docker.NewName("client");
        var network = Docker.NewName("network");
        // Without a network, a copy that exists already is good enough.
        await Docker.TryRunAsync(["pull", "--quiet", Docker.ToolImage], cancellationToken);
        try
        {
            await Docker.RunAsync(["network", "create", "--label", Docker.Label, network], cancellationToken);
            await Docker.RunAsync(server.RunArguments(name, "--network", network, "--network-alias", ServerHost), cancellationToken);
            var facts = (await EnvironmentFacts.ReadHostAsync(cancellationToken)).Or(server.ToFacts());

            // The shared process namespace lets the client read the memory and CPU time of the server.
            var output = await Docker.RunAsync(
                [
                    "run", "--rm", "--name", client, "--label", Docker.Label, "--network", network, "--pid", $"container:{name}", "--cgroupns", "host",
                    .. Docker.MountTool(), Docker.ToolImage,
                    "dotnet", "/tool/Route127.Bench.Load.dll", "client",
                    "--host", ServerHost,
                    "--server-mode", server.Image.ServerMode,
                    "--options", JsonSerializer.Serialize(options, LoadJson.Default.LoadOptions),
                    "--facts", JsonSerializer.Serialize(facts, BenchJson.Default.EnvironmentFacts),
                ],
                cancellationToken);
            return JsonSerializer.Deserialize(output, BenchJson.Default.BenchResult)!;
        }
        catch (DockerException exception) when (exception.ExitCode == UnsupportedExitCode)
        {
            throw new UnsupportedTargetException(exception.ErrorOutput!, exception);
        }
        catch (DockerException exception)
        {
            throw new InvalidOperationException($"{exception.Message}\n{await ServerContainer.DescribeFailureAsync(name)}", exception);
        }
        finally
        {
            await Docker.RemoveContainersAsync(client, name);
            await Docker.TryRunAsync(["network", "rm", network], CancellationToken.None);
        }
    }

    /// <summary>Runs in the client container.</summary>
    public static async Task<BenchResult> RunClientAsync(
        string host,
        string serverMode,
        LoadOptions options,
        EnvironmentFacts facts,
        CancellationToken cancellationToken)
    {
        HealthProbe.WaitUntilReady(host, HealthProbe.DefaultPort, TimeSpan.FromSeconds(30), cancellationToken);
        if (!await AmqpHeader.IsAnsweredAsync(host, AmqpPort, cancellationToken))
        {
            throw new UnsupportedTargetException($"The server does not support the preset {options.Preset}: nothing speaks AMQP on port {AmqpPort}.");
        }

        return await LoadResult.RunAsync(
            ClientTypes.Create(options.Client, $"Endpoint=sb://{host};SharedAccessKeyName=bench;SharedAccessKey=bench;UseDevelopmentEmulator=true"),
            options,
            serverMode,
            facts,
            () => ProcFs.Read(1),
            cancellationToken);
    }
}
