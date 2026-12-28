using System.Net;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using TUnit.Core.Interfaces;

namespace Route127.Azure.Conformance.Harness;

/// <summary>
/// The broker that all tests of a run share. A test gets connection strings, clients and entities only from here, so it
/// does not know how the broker was started. Use it with
/// <c>[ClassDataSource&lt;Route127Session&gt;(Shared = SharedType.PerTestSession)]</c>. Only tests that list all the queues or
/// topics of the namespace have a broker of their own, with <see cref="Exclusive"/>, and those for the Premium tier use
/// <see cref="PremiumSession"/>.
/// </summary>
public class Route127Session : IAsyncInitializer, IAsyncDisposable, ITestEndEventReceiver
{
    /// <summary>
    /// The key of the broker for tests that list all queues or topics, which are also not parallel with each other. The SDK reads
    /// a list page by page, so an entity that another test creates or deletes in between would move the rest, and one could be
    /// missing or appear twice. That is so with Azure too.
    /// </summary>
    public const string Exclusive = "Exclusive";

    private IServerUnderTest? _server;
    private AdminProvisioner? _provisioner;

    /// <summary>For <c>ServiceBusClient</c>.</summary>
    public string ConnectionString => Server.ConnectionString;

    /// <summary>For <c>ServiceBusAdministrationClient</c>.</summary>
    public string AdministrationConnectionString => Server.AdministrationConnectionString;

    /// <summary>For a test that sends raw frames instead of using the SDK.</summary>
    public DnsEndPoint AmqpEndPoint => Server.AmqpEndPoint;

    /// <summary>Whether the server has the option for the Premium tier.</summary>
    protected virtual bool IsPremium => false;

    private IServerUnderTest Server => _server ?? throw new InvalidOperationException("The session has not started.");

    /// <summary>Stops the run before the first test when no server can start, for example because the image is missing.</summary>
    [Before(TestSession)]
    public static Task CheckServerAsync(CancellationToken cancellationToken) => ServerUnderTest.CheckAsync(cancellationToken);

    public async Task InitializeAsync()
    {
        _server = await ServerUnderTest.StartAsync(IsPremium);
        _provisioner = new AdminProvisioner(CreateAdministrationClient());
    }

    /// <summary>Creates a client that the test disposes.</summary>
    /// <param name="options">
    /// By default a 15 second try timeout and 3 retries, as in the live tests of the SDK:
    /// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Infrastructure/ServiceBusLiveTestBase.cs#L16-L34
    /// A test that expects a timeout or a retriable error uses a short timeout and no retries.
    /// </param>
    public ServiceBusClient CreateClient(ServiceBusClientOptions? options = null) =>
        new(ConnectionString, options ?? CreateDefaultOptions());

    /// <summary>
    /// Creates a client that reaches the broker through a proxy of its own, for a test that breaks its connections. The test
    /// ends with <see cref="ProxiedClient.AssertServerHoldsNoConnectionAsync"/>.
    /// </summary>
    /// <param name="options">The same defaults as for <see cref="CreateClient"/>. The idle timeout is replaced.</param>
    public ProxiedClient CreateProxiedClient(ServiceBusClientOptions? options = null) =>
        new(Server.AmqpEndPoint, options ?? CreateDefaultOptions(), Server.GetLogSinceAsync);

    /// <summary>Returns the connections that the debug log of the server shows since a moment.</summary>
    internal async Task<IReadOnlyList<LoggedConnection>> ReadConnectionsAsync(DateTimeOffset since, CancellationToken cancellationToken) =>
        ServerLog.ReadConnections(await Server.GetLogSinceAsync(since, cancellationToken));

    /// <summary>Creates a client that reaches the broker in one of the ways that it supports. The test disposes it.</summary>
    public ServiceBusClient CreateClientFor(ClientRoute route) => CreateClientFor(route, CreateDefaultOptions());

    /// <summary>The same, for a test that has to know when the server has ended the connections of the client.</summary>
    public ServiceBusClient CreateClientFor(ClientRoute route, out ClientConnections connections)
    {
        var options = CreateDefaultOptions();
        connections = new ClientConnections(options, Server.GetLogSinceAsync);
        return CreateClientFor(route, options);
    }

    /// <param name="version">By default the latest version that the SDK knows, as for an application.</param>
    public ServiceBusAdministrationClient CreateAdministrationClient(
        ServiceBusAdministrationClientOptions.ServiceVersion version = ServiceBusAdministrationClientOptions.ServiceVersion.V2024_05) =>
        new(AdministrationConnectionString, new ServiceBusAdministrationClientOptions(version));

    /// <summary>Creates the entities of a topology for one test. Disposing the scope deletes them.</summary>
    public Task<EntityScope> CreateAsync(Topology topology, CancellationToken cancellationToken = default) =>
        (_provisioner ?? throw new InvalidOperationException("The session has not started.")).CreateAsync(topology, cancellationToken);

    async ValueTask ITestEndEventReceiver.OnTestEnd(TestContext context)
    {
        if (_server is not null)
        {
            await _server.WriteLogOnFailureAsync(context);
        }
    }

    private ServiceBusClient CreateClientFor(ClientRoute route, ServiceBusClientOptions options)
    {
        options.TransportType = route == ClientRoute.Tcp ? ServiceBusTransportType.AmqpTcp : ServiceBusTransportType.AmqpWebSockets;
        return new(route == ClientRoute.WebSocketToHttpPort ? AdministrationConnectionString : ConnectionString, options);
    }

    private static ServiceBusClientOptions CreateDefaultOptions() => new()
    {
        RetryOptions = new ServiceBusRetryOptions { TryTimeout = TimeSpan.FromSeconds(15), MaxRetries = 3 },
    };

    public async ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);
        if (_server is not null)
        {
            await _server.DisposeAsync();
        }
    }
}
