using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Configurations;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Images;

namespace Route127.Azure.Conformance.Harness;

public sealed record Route127ContainerOptions
{
    /// <summary>The text of <c>Config.json</c>, or <see langword="null"/> to start without the file.</summary>
    public string? ConfigJson { get; init; }

    public IReadOnlyDictionary<string, string> Environment { get; init; } = new Dictionary<string, string>();

    public long MemoryLimitInBytes { get; init; } = 512 * 1024 * 1024;
}

/// <summary>
/// One running Route127 container. Only a test about the container itself uses it directly, and such a test has
/// <c>[Category("Container")]</c>. Every other test uses <see cref="Route127Session"/>.
/// </summary>
public sealed class Route127Container : IAsyncDisposable
{
    /// <summary>Where the server reads its configuration, as in Microsoft's emulator.</summary>
    public const string ConfigPath = "/ServiceBus_Emulator/ConfigFiles/Config.json";

    private const int AmqpPort = 5672;
    private const int HttpPort = 5300;

    private static readonly TimeSpan StartLimit = TimeSpan.FromSeconds(30);

    private readonly IContainer _container;
    private readonly DirectoryInfo? _configDirectory;
    private string? _finalLog;

    private Route127Container(Route127ContainerOptions options)
    {
        var builder = new ContainerBuilder(Route127Image.Name)
            .WithImagePullPolicy(PullPolicy.Never)
            .WithPortBinding(AmqpPort, assignRandomHostPort: true)
            .WithPortBinding(HttpPort, assignRandomHostPort: true)
            .WithEnvironment(options.Environment)
            .WithCreateParameterModifier(parameters =>
            {
                var host = parameters.HostConfig!;
                host.ReadonlyRootfs = true;
                host.Memory = options.MemoryLimitInBytes;
            })
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(
                request => request.ForPort(HttpPort).ForPath("/health"),
                wait => wait.WithTimeout(StartLimit).WithInterval(TimeSpan.FromMilliseconds(100))));

        if (options.ConfigJson is not null)
        {
            _configDirectory = Directory.CreateTempSubdirectory("route127-");
            builder = builder.WithBindMount(WriteConfig(_configDirectory, options.ConfigJson), ConfigPath, AccessMode.ReadOnly);
        }

        _container = builder.Build();
    }

    /// <summary>The container id. It stays available after the container is gone, for the log of a failed test.</summary>
    public string Id { get; private set; } = "";

    /// <summary>For <c>ServiceBusClient</c>.</summary>
    public string ConnectionString => CreateConnectionString(AmqpPort);

    /// <summary>For <c>ServiceBusAdministrationClient</c>, which takes the HTTP port from the connection string.</summary>
    public string AdministrationConnectionString => CreateConnectionString(HttpPort);

    public Uri HttpBaseAddress => new($"http://{_container.Hostname}:{_container.GetMappedPublicPort(HttpPort)}");

    /// <summary>
    /// Starts a container for the current test, and waits until it is healthy. If the test fails, its output gets the log.
    /// </summary>
    public static async Task<Route127Container> StartAsync(Route127ContainerOptions? options = null, CancellationToken cancellationToken = default)
    {
        var container = await StartSharedAsync(options ?? new(), cancellationToken);
        if (TestContext.Current is { } test)
        {
            test.Events.OnTestEnd!.Add(async (_, context) => await container.WriteLogOnFailureAsync(context));
        }

        return container;
    }

    /// <summary>Starts a container that does not belong to one test.</summary>
    internal static async Task<Route127Container> StartSharedAsync(Route127ContainerOptions options, CancellationToken cancellationToken = default)
    {
        var container = new Route127Container(options);
        try
        {
            await container._container.StartAsync(cancellationToken);
            container.Id = container._container.Id;
            return container;
        }
        catch (Exception exception)
        {
            await container.DisposeAsync();
            cancellationToken.ThrowIfCancellationRequested();
            throw new InvalidOperationException(
                $"The Route127 container did not become healthy ({exception.GetType().Name}). Its log:\n{container._finalLog}", exception);
        }
    }

    /// <summary>Returns the standard output and standard error of the server.</summary>
    /// <param name="since">Leaves out older lines.</param>
    /// <param name="cancellationToken">Cancels the request to Docker.</param>
    public async Task<string> GetLogAsync(DateTimeOffset? since = null, CancellationToken cancellationToken = default)
    {
        var (output, error) = await _container.GetLogsAsync(
            since?.UtcDateTime ?? default, timestampsEnabled: false, ct: cancellationToken);
        return output + error;
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            // The container has no id when Docker could not create it.
            _finalLog ??= _container.State == TestcontainersStates.Undefined ? "" : await GetLogAsync();
        }
        finally
        {
            await _container.DisposeAsync();
            if (_configDirectory is { Exists: true })
            {
                _configDirectory.Delete(recursive: true);
                _configDirectory.Refresh();
            }
        }
    }

    /// <summary>Adds the log lines since the start of a test to its output, if it failed.</summary>
    internal async Task WriteLogOnFailureAsync(TestContext test)
    {
        if (test.Execution.Result?.State is not (TestState.Failed or TestState.Timeout))
        {
            return;
        }

        // The extra second allows for a small difference between the clocks of the host and the Docker engine.
        var log = _finalLog ?? await GetLogAsync(test.Execution.TestStart?.AddSeconds(-1));
        test.Output.WriteLine($"Log of container {Id[..12]} during this test, including lines from tests that ran at the same time:\n{log}");
    }

    private static string WriteConfig(DirectoryInfo directory, string json)
    {
        var path = Path.Combine(directory.FullName, "Config.json");
        File.WriteAllText(path, json);

        if (!OperatingSystem.IsWindows())
        {
            // The server runs as user 1654, and temporary directories are private to the current user.
            directory.UnixFileMode |= UnixFileMode.GroupRead | UnixFileMode.GroupExecute | UnixFileMode.OtherRead | UnixFileMode.OtherExecute;
            File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.GroupRead | UnixFileMode.OtherRead);
        }

        return path;
    }

    private string CreateConnectionString(int port) =>
        $"Endpoint=sb://{_container.Hostname}:{_container.GetMappedPublicPort(port)};"
        + "SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
}
