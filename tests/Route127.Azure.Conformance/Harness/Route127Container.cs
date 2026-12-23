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

    /// <summary>
    /// Allows <see cref="Route127Container.RestartAsync"/>. A second container then holds the network and the ports of the
    /// server, so that they stay the same. Docker gives a restarted container new ports, and can give the old ones to the
    /// container of another test at any moment.
    /// </summary>
    public bool CanRestart { get; init; }
}

/// <summary>
/// One running Route127 container. Only a test about the container itself uses it directly, and such a test has
/// <c>[Category("Container")]</c>. Every other test uses <see cref="Route127Session"/>.
/// </summary>
public sealed class Route127Container : IServerUnderTest
{
    /// <summary>Where the server reads its configuration, as in Microsoft's emulator.</summary>
    public const string ConfigPath = "/ServiceBus_Emulator/ConfigFiles/Config.json";

    private const int AmqpPort = 5672;
    private const int HttpPort = 5300;
    private const int TlsPort = 5671;

    // The container that holds the network only sleeps.
    private const long NetworkMemoryLimitInBytes = 16 * 1024 * 1024;

    // Only ends a start that hangs. Testcontainers ends this wait when the container stops. It has a limit of its own, 15 seconds,
    // for a container that stops before its ports are mapped.
    private static readonly TimeSpan StartLimit = TimeSpan.FromMinutes(5);

    private readonly IContainer _container;
    private readonly IContainer? _network;
    private readonly DirectoryInfo? _fileDirectory;
    private ServerClock _clock = ServerClock.Same;
    private string? _finalLog;

    private Route127Container(Route127ContainerOptions options)
    {
        var builder = new ContainerBuilder(Route127Image.Name)
            .WithImagePullPolicy(PullPolicy.Never)
            // The tests of network faults find their connections in the debug log.
            .WithEnvironment("ROUTE127_LOG_LEVEL", "debug")
            .WithEnvironment(options.Environment)
            .WithCreateParameterModifier(parameters =>
            {
                var host = parameters.HostConfig!;
                host.ReadonlyRootfs = true;
                host.Memory = options.MemoryLimitInBytes;
                if (_network is not null)
                {
                    host.NetworkMode = $"container:{_network.Id}";
                }
            })
            .WithWaitStrategy(Wait.ForUnixContainer().AddCustomWaitStrategy(
                new UntilHealthy(this),
                wait => wait.WithTimeout(StartLimit).WithInterval(TimeSpan.FromMilliseconds(100))));

        if (options.CanRestart)
        {
            _network = PublishPorts(
                new ContainerBuilder(ToolsImage.Name)
                    .WithImagePullPolicy(PullPolicy.Never)
                    .WithCommand("sleep", "infinity")
                    .WithCreateParameterModifier(parameters =>
                    {
                        var host = parameters.HostConfig!;
                        host.ReadonlyRootfs = true;
                        host.Memory = NetworkMemoryLimitInBytes;
                    }),
                options).Build();
        }
        else
        {
            builder = PublishPorts(builder, options);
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
    public string ConnectionString => ConnectionStrings.For(AmqpEndPoint);

    /// <summary>For <c>ServiceBusAdministrationClient</c>, which takes the HTTP port from the connection string.</summary>
    public string AdministrationConnectionString => ConnectionStrings.For(GetEndPoint(HttpPort));

    /// <summary>The target of a <see cref="FaultProxy"/>.</summary>
    public DnsEndPoint AmqpEndPoint => GetEndPoint(AmqpPort);

    /// <summary>The port for TLS. Only with <see cref="Route127ContainerOptions.PublishTlsPort"/>.</summary>
    public DnsEndPoint TlsEndPoint => GetEndPoint(TlsPort);

    public Uri HttpBaseAddress => new($"http://{PortOwner.Hostname}:{PortOwner.GetMappedPublicPort(HttpPort)}");

    private IContainer PortOwner => _network ?? _container;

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
            if (container._network is not null)
            {
                await container._network.StartAsync(cancellationToken);
            }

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
    /// answers. It keeps its ports. Needs <see cref="Route127ContainerOptions.CanRestart"/>.
    /// </summary>
    public async Task RestartAsync(CancellationToken cancellationToken)
    {
        if (_network is null)
        {
            throw new InvalidOperationException($"Set {nameof(Route127ContainerOptions.CanRestart)} to restart this container.");
        }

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
    public Task<string> GetLogSinceAsync(DateTimeOffset since, CancellationToken cancellationToken) =>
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
            try
            {
                await _container.DisposeAsync();
            }
            finally
            {
                try
                {
                    if (_network is not null)
                    {
                        await _network.DisposeAsync();
                    }
                }
                finally
                {
                    if (_fileDirectory is { Exists: true })
                    {
                        _fileDirectory.Delete(recursive: true);
                        _fileDirectory.Refresh();
                    }
                }
            }
        }
    }

    /// <summary>Adds the log lines since the start of a test to its output, if it failed.</summary>
    public async Task WriteLogOnFailureAsync(TestContext test)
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

    private static ContainerBuilder PublishPorts(ContainerBuilder builder, Route127ContainerOptions options)
    {
        builder = builder.WithPortBinding(AmqpPort, assignRandomHostPort: true).WithPortBinding(HttpPort, assignRandomHostPort: true);
        return options.PublishTlsPort ? builder.WithPortBinding(TlsPort, assignRandomHostPort: true) : builder;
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

    private DnsEndPoint GetEndPoint(int port) => new(PortOwner.Hostname, PortOwner.GetMappedPublicPort(port));

    /// <summary>The strategies of Testcontainers look for the ports on the container that they wait for.</summary>
    private sealed class UntilHealthy(Route127Container server) : IWaitUntil
    {
        // A port that does not answer must not use up the time for the other attempts.
        private static readonly TimeSpan AttemptLimit = TimeSpan.FromSeconds(5);

        public async Task<bool> UntilAsync(IContainer container)
        {
            using var http = new HttpClient { BaseAddress = server.HttpBaseAddress, Timeout = AttemptLimit };
            try
            {
                using var response = await http.GetAsync("/health");
                return response.IsSuccessStatusCode;
            }
            catch (Exception exception) when (exception is HttpRequestException or OperationCanceledException)
            {
                return false;
            }
        }
    }
}
