using System.Net;
using System.Text;
using Azure.Messaging.ServiceBus;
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

    /// <summary>Files to mount, with their path in the container as the key.</summary>
    public IReadOnlyDictionary<string, byte[]> Files { get; init; } = new Dictionary<string, byte[]>();

    /// <summary>Makes the port for TLS reachable. <see cref="Environment"/> turns TLS on.</summary>
    public bool PublishTlsPort { get; init; }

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
    private const int TlsPort = 5671;

    private static readonly TimeSpan StartLimit = TimeSpan.FromSeconds(30);

    private readonly IContainer _container;
    private readonly DirectoryInfo? _fileDirectory;
    private ServerClock _clock = ServerClock.Same;
    private string? _finalLog;

    private Route127Container(Route127ContainerOptions options)
    {
        var builder = new ContainerBuilder(Route127Image.Name)
            .WithImagePullPolicy(PullPolicy.Never)
            .WithPortBinding(AmqpPort, assignRandomHostPort: true)
            .WithPortBinding(HttpPort, assignRandomHostPort: true)
            // The tests of network faults find their connections in the debug log.
            .WithEnvironment("ROUTE127_LOG_LEVEL", "debug")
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

        if (options.PublishTlsPort)
        {
            builder = builder.WithPortBinding(TlsPort, assignRandomHostPort: true);
        }

        var files = options.Files.ToDictionary();
        if (options.ConfigJson is not null)
        {
            files.Add(ConfigPath, Encoding.UTF8.GetBytes(options.ConfigJson));
        }

        if (files.Count > 0)
        {
            _fileDirectory = Directory.CreateTempSubdirectory("route127-");
            foreach (var (path, content) in files)
            {
                builder = builder.WithBindMount(WriteFile(_fileDirectory, Path.GetFileName(path), content), path, AccessMode.ReadOnly);
            }
        }

        _container = builder.Build();
    }

    /// <summary>The container id. It stays available after the container is gone, for the log of a failed test.</summary>
    public string Id { get; private set; } = "";

    /// <summary>For <c>ServiceBusClient</c>.</summary>
    public string ConnectionString => CreateConnectionString(AmqpEndPoint);

    /// <summary>For <c>ServiceBusAdministrationClient</c>, which takes the HTTP port from the connection string.</summary>
    public string AdministrationConnectionString => CreateConnectionString(GetEndPoint(HttpPort));

    /// <summary>The target of a <see cref="FaultProxy"/>. The port can be another one after a restart.</summary>
    public DnsEndPoint AmqpEndPoint => GetEndPoint(AmqpPort);

    /// <summary>The port for TLS. Only with <see cref="Route127ContainerOptions.PublishTlsPort"/>.</summary>
    public DnsEndPoint TlsEndPoint => GetEndPoint(TlsPort);

    public Uri HttpBaseAddress => new($"http://{_container.Hostname}:{_container.GetMappedPublicPort(HttpPort)}");

    /// <summary>
    /// Starts a container for the current test, and waits until it is healthy and its AMQP port answers. If the test
    /// fails, its output gets the log.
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
            container._clock = await ServerClock.CompareAsync(container.HttpBaseAddress, cancellationToken);
            await container.CheckAmqpPortAsync(cancellationToken);
            return container;
        }
        catch (Exception exception)
        {
            await container.DisposeAsync();
            cancellationToken.ThrowIfCancellationRequested();
            var problem = exception is AmqpPortException
                ? exception.Message
                : $"The Route127 container did not become healthy ({exception.GetType().Name}).";
            throw new InvalidOperationException($"{problem} The log of the container:\n{container._finalLog}", exception);
        }
    }

    /// <summary>
    /// Stops the server and starts it again in the same container, and waits until it is healthy and its AMQP port
    /// answers. Docker can choose other ports, so read the connection strings and end points again.
    /// </summary>
    public async Task RestartAsync(CancellationToken cancellationToken)
    {
        await _container.StopAsync(cancellationToken);
        await _container.StartAsync(cancellationToken);
        await CheckAmqpPortAsync(cancellationToken);
    }

    /// <summary>The wait strategy only checks the HTTP port.</summary>
    private Task CheckAmqpPortAsync(CancellationToken cancellationToken) =>
        AmqpPortCheck.RequireAsync(AmqpEndPoint, AmqpPortCheck.DefaultLimit, cancellationToken);

    /// <summary>Creates a client behind a proxy of its own, for a test that breaks connections.</summary>
    public ProxiedClient CreateProxiedClient(ServiceBusClientOptions options) =>
        new(AmqpEndPoint, options, GetLogSinceAsync);

    /// <summary>Returns the log since a moment on the clock of the tests.</summary>
    internal Task<string> GetLogSinceAsync(DateTimeOffset since, CancellationToken cancellationToken) =>
        // The extra second allows for the error of the comparison of the clocks.
        GetLogAsync(_clock.ToServerTime(since).AddSeconds(-1), cancellationToken);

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
            if (_fileDirectory is { Exists: true })
            {
                _fileDirectory.Delete(recursive: true);
                _fileDirectory.Refresh();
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

        if (_clock.Warning is { } warning)
        {
            test.Output.WriteLine(warning);
        }

        // The extra second allows for a small difference between the clocks of the host and the Docker engine.
        var log = _finalLog ?? await GetLogAsync(test.Execution.TestStart is { } start ? _clock.ToServerTime(start).AddSeconds(-1) : null);
        test.Output.WriteLine($"Log of container {Id[..12]} during this test, including lines from tests that ran at the same time:\n{log}");
    }

    private static string WriteFile(DirectoryInfo directory, string name, byte[] content)
    {
        var path = Path.Combine(directory.FullName, name);
        File.WriteAllBytes(path, content);

        if (!OperatingSystem.IsWindows())
        {
            // The server runs as user 1654, and temporary directories are private to the current user.
            directory.UnixFileMode |= UnixFileMode.GroupRead | UnixFileMode.GroupExecute | UnixFileMode.OtherRead | UnixFileMode.OtherExecute;
            File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.GroupRead | UnixFileMode.OtherRead);
        }

        return path;
    }

    internal static string CreateConnectionString(DnsEndPoint endPoint) =>
        $"Endpoint=sb://{endPoint.Host}:{endPoint.Port};"
        + "SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private DnsEndPoint GetEndPoint(int port) => new(_container.Hostname, _container.GetMappedPublicPort(port));
}
