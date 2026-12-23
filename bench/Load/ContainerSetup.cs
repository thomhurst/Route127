using System.Text.Json;
using Route127.Bench.Common;
using Route127.Bench.Load.Mixed;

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

    /// <summary>The server is the first process of its container, and the client shares its process ids.</summary>
    private const int ServerProcess = 1;

    public static Task<BenchResult> RunAsync(ServerContainer server, LoadOptions options, CancellationToken cancellationToken) =>
        RunAsync(
            server, "client", JsonSerializer.Serialize(options, LoadJson.Default.LoadOptions),
            CpuSetArguments(options.ServerCpuSet), _ => CpuSetArguments(options.ClientCpuSet), cancellationToken);

    private static string[] CpuSetArguments(string? cpus) => cpus is null ? [] : ["--cpuset-cpus", cpus];

    /// <summary>Runs the mixed soak, with <c>/tmp</c> of the server shared, because its diagnostic socket is there.</summary>
    public static Task<BenchResult> RunMixedSoakAsync(ServerContainer server, MixedSoakOptions options, CancellationToken cancellationToken) =>
        RunAsync(
            server, "mixed-client", JsonSerializer.Serialize(options, MixedSoakJson.Default.MixedSoakOptions), ["--volume", "/tmp"],
            // The volume has no name, so Docker removes it with the server.
            name => ["--volumes-from", name], cancellationToken);

    private static async Task<BenchResult> RunAsync(
        ServerContainer server, string command, string options, string[] serverArguments, Func<string, string[]> clientArguments, CancellationToken cancellationToken)
    {
        var name = Docker.NewName("server");
        var client = Docker.NewName("client");
        var network = Docker.NewName("network");
        // Without a network, a copy that exists already is good enough.
        await Docker.TryRunAsync(["pull", "--quiet", Docker.ToolImage], cancellationToken);
        try
        {
            await Docker.RunAsync(["network", "create", "--label", Docker.Label, network], cancellationToken);
            await Docker.RunAsync(server.RunArguments(name, ["--network", network, "--network-alias", ServerHost, .. serverArguments]), cancellationToken);
            var facts = (await EnvironmentFacts.ReadHostAsync(cancellationToken)).Or(server.ToFacts());

            // The shared process namespace lets the client read the memory and CPU time of the server.
            var output = await Docker.RunAsync(
                [
                    "run", "--rm", "--name", client, "--label", Docker.Label, "--network", network, "--pid", $"container:{name}", "--cgroupns", "host",
                    .. clientArguments(name), .. Docker.MountTool(), Docker.ToolImage,
                    "dotnet", "/tool/Route127.Bench.Load.dll", command,
                    "--host", ServerHost,
                    "--server-mode", server.Image.ServerMode,
                    "--options", options,
                    "--facts", JsonSerializer.Serialize(facts, BenchJson.Default.EnvironmentFacts),
                ],
                cancellationToken);
            var result = JsonSerializer.Deserialize(output, BenchJson.Default.BenchResult)!;
            if (result.Failure is not null)
            {
                // The container is removed below, and the reason can be in its log.
                await Console.Error.WriteLineAsync(await ServerContainer.DescribeFailureAsync(name));
            }

            return result;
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
        await WaitUntilReadyAsync(host, $"the preset {options.Preset}", cancellationToken);
        return await LoadResult.RunAsync(
            ClientTypes.Create(options.Client, options.Tls ? TlsConnectionStringOf(host) : ConnectionStringOf(host), options.Tls),
            options,
            serverMode,
            facts,
            () => ProcFs.Read(ServerProcess),
            cancellationToken);
    }

    /// <summary>Runs in the client container.</summary>
    public static async Task<BenchResult> RunMixedSoakClientAsync(
        string host,
        string serverMode,
        MixedSoakOptions options,
        EnvironmentFacts facts,
        CancellationToken cancellationToken)
    {
        await WaitUntilReadyAsync(host, "the mixed soak run", cancellationToken);
        await using var gauges = await EventPipeGaugeReader.StartAsync(ServerProcess, cancellationToken);
        return await LoadResult.RunMixedSoakAsync(
            new MixedSoak(ConnectionStringOf(host), options, gauges, () => ProcFs.Read(ServerProcess)), options, serverMode, facts, cancellationToken);
    }

    private static string ConnectionStringOf(string host) =>
        $"Endpoint=sb://{host};SharedAccessKeyName=bench;SharedAccessKey=bench;UseDevelopmentEmulator=true";

    /// <summary>Without <c>UseDevelopmentEmulator=true</c>, because the SDK would not use TLS then.</summary>
    private static string TlsConnectionStringOf(string host) =>
        $"Endpoint=sb://{host}:{ServerContainer.TlsPort};SharedAccessKeyName=bench;SharedAccessKey=bench";

    private static async Task WaitUntilReadyAsync(string host, string load, CancellationToken cancellationToken)
    {
        HealthProbe.WaitUntilReady(host, HealthProbe.DefaultPort, TimeSpan.FromSeconds(30), cancellationToken);
        if (!await AmqpHeader.IsAnsweredAsync(host, AmqpPort, cancellationToken))
        {
            throw new UnsupportedTargetException($"The server does not support {load}: nothing speaks AMQP on port {AmqpPort}.");
        }
    }
}
