using System.CommandLine;
using System.CommandLine.Parsing;
using System.Globalization;

namespace Route127.Bench.Common;

/// <summary>How the tools run the server container.</summary>
public sealed record ServerContainer(ImageFacts Image, double Cpus, string Memory, IReadOnlyList<string> Environment, string? ConfigFile)
{
    /// <summary>
    /// Where Microsoft's emulator reads its configuration. Route127.Azure accepts the same file at the same path.
    /// </summary>
    private const string ConfigPath = "/ServiceBus_Emulator/ConfigFiles/Config.json";

    /// <summary>The port with TLS inside the container.</summary>
    public const int TlsPort = 5671;

    /// <summary>Whether the server also listens on <see cref="TlsPort"/>, with a certificate that it creates, and the clients use that port.</summary>
    public bool Tls { get; init; }

    public string[] RunArguments(string name, params string[] options) =>
    [
        "run", "--detach", "--name", name, "--label", Docker.Label,
        "--cpus", Cpus.ToString(CultureInfo.InvariantCulture), "--memory", Memory,
        .. Environment.SelectMany(variable => new[] { "--env", variable }),
        .. Tls ? ["--env", "ROUTE127_TLS_SELF_SIGNED=true"] : Array.Empty<string>(),
        .. ConfigFile is null ? Array.Empty<string>() : ["--volume", $"{Path.GetFullPath(ConfigFile)}:{ConfigPath}:ro"],
        .. options,
        Image.Reference,
    ];

    /// <summary>Runs a container, and explains an early exit with the last lines of its log.</summary>
    public static async Task<string> DescribeFailureAsync(string name)
    {
        var state = await Docker.TryRunAsync(["inspect", "--format", "{{.State.Status}}, exit code {{.State.ExitCode}}", name], CancellationToken.None);
        var log = await Docker.TryRunAsync(["logs", "--tail", "20", name], CancellationToken.None);
        return $"The server container is {state ?? "gone"}.{(string.IsNullOrEmpty(log) ? "" : $" Its last output was:\n{log}")}";
    }

    public EnvironmentFacts ToFacts() => new()
    {
        Image = Image.Reference,
        ImageDigest = Image.Digest,
        ServerDotnetVersion = Image.DotnetVersion,
        ServerGcMode = Image.GcMode,
        ServerEnvironment = Environment.Count == 0 ? null : string.Join(" ", Environment),
        Transport = Tls ? "tls" : "tcp",
        ContainerLimits = new ContainerLimits(Cpus, Memory),
    };
}

/// <summary>The command line options that describe the server container.</summary>
public sealed class ServerContainerOptions
{
    private readonly Option<double> _cpus = new("--server-cpus")
    {
        Description = "CPU limit of the server container.",
        DefaultValueFactory = _ => 4,
    };

    private readonly Option<string> _memory = new("--server-memory")
    {
        Description = "Memory limit of the server container.",
        DefaultValueFactory = _ => "512m",
    };

    private readonly Option<string[]> _environment = new("--server-env")
    {
        Description = "An environment variable for the server container, as NAME=VALUE. Can be repeated.",
        DefaultValueFactory = _ => [],
    };

    private readonly Option<string?> _config = new("--server-config")
    {
        Description = "A Config.json to mount into the server container.",
    };

    private readonly Option<string?> _dotnetVersion = new("--server-dotnet-version")
    {
        Description = $"The .NET version of the server, for the result file. Read from the image label {Docker.DotnetVersionLabel} by default.",
    };

    private readonly Option<string?> _gcMode = new("--server-gc")
    {
        Description = $"The garbage collector mode of the server, for the result file. Read from the image label {Docker.GcModeLabel} by default.",
    };

    private Option[] All => [_cpus, _memory, _environment, _config, _dotnetVersion, _gcMode];

    public void AddTo(Command command)
    {
        foreach (var option in All)
        {
            command.Add(option);
        }
    }

    /// <summary>Returns the names of the options that the user has given.</summary>
    public IEnumerable<string> FindGiven(CommandResult command) =>
        All.Where(option => command.GetResult(option) is { Implicit: false }).Select(option => option.Name);

    public async Task<ServerContainer> ReadAsync(ParseResult arguments, string image, CancellationToken cancellationToken)
    {
        var facts = await Docker.InspectImageAsync(image, cancellationToken);
        return new ServerContainer(
            facts with
            {
                DotnetVersion = arguments.GetValue(_dotnetVersion) ?? facts.DotnetVersion,
                GcMode = arguments.GetValue(_gcMode) ?? facts.GcMode,
            },
            arguments.GetValue(_cpus),
            arguments.GetValue(_memory)!,
            arguments.GetValue(_environment)!,
            arguments.GetValue(_config));
    }
}
