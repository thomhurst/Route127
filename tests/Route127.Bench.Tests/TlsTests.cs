using Route127.Azure;
using Route127.Azure.Tests;
using Route127.Azure.Tls;
using Route127.Bench.Common;
using Route127.Bench.Footprint;
using Route127.Bench.Load;

namespace Route127.Bench.Tests;

/// <summary>Uses the port with TLS of the real server. It accepts nothing else, so a client that connects uses TLS.</summary>
public class TlsTests
{
    private const string Queue = "bench-queue";

    private const string Config = """
        { "UserConfig": { "Namespaces": [ { "Name": "sbemulatorns", "Queues": [ { "Name": "bench-queue" } ] } ] } }
        """;

    [Test]
    [MatrixDataSource]
    public async Task Runs_the_preset_without_losing_a_message(
        [Matrix(ClientTypes.Raw, ClientTypes.Sdk)] string client,
        [Matrix(1_024, 204_800)] int size)
    {
        await using var server = await StartServerAsync();
        var target = ClientTypes.Create(
            client, $"Endpoint=sb://127.0.0.1:{server.TlsPort};SharedAccessKeyName=bench;SharedAccessKey=bench", tls: true);

        var outcome = await new LoadRun(
            target,
            LoadRunTests.CreateOptions("peek-lock-complete") with { MessageBytes = size, Messages = 200 },
            TimeProvider.System,
            OpenLoop.WaitPreciselyAsync,
            () => null).RunAsync(CancellationToken.None);

        await Assert.That(outcome.Failure).IsNull();
        await Assert.That(LoadRunTests.ValueOf(outcome, "messages")).IsGreaterThanOrEqualTo(200);
    }

    [Test]
    public async Task The_raw_client_reports_a_failed_handshake()
    {
        await using var server = await StartServerAsync();
        var target = ClientTypes.Create(
            ClientTypes.Raw, $"Endpoint=sb://127.0.0.1:{server.AmqpPort};SharedAccessKeyName=bench;SharedAccessKey=bench", tls: true);

        await Assert.That(() => target.ConnectAsync(CancellationToken.None)).Throws<IOException>();
    }

    [Test]
    public async Task The_footprint_tool_opens_a_link()
    {
        await using var server = await StartServerAsync();
        await using var client = AmqpCheck.CreateTlsClient("127.0.0.1", server.TlsPort!.Value);

        await AmqpCheck.OpenLinkAsync(client, Queue, CancellationToken.None);
    }

    [Test]
    [Arguments(true, "tls")]
    [Arguments(false, "tcp")]
    public async Task The_container_and_the_result_say_whether_TLS_is_on(bool tls, string transport)
    {
        var server = new ServerContainer(new ImageFacts("image", "digest", [], null, null, null), 4, "512m", [], null) { Tls = tls };

        await Assert.That(server.RunArguments("name").Contains("ROUTE127_TLS_SELF_SIGNED=true")).IsEqualTo(tls);
        await Assert.That(server.ToFacts().Transport).IsEqualTo(transport);
    }

    [Test]
    [Arguments("--in-process")]
    [Arguments("--target", "Endpoint=sb://localhost")]
    public async Task Only_a_server_that_the_tool_starts_can_have_TLS(params string[] options)
    {
        await Assert.That(await Load.Program.Main(["throughput", "--preset", "send-single", "--output", "unused.json", "--tls", .. options])).IsEqualTo(1);
    }

    private static Task<EmulatorServer> StartServerAsync() =>
        TestServer.StartAsync(new EmulatorServerOptions { ConfigJson = Config, Tls = new TlsOptions { SelfSigned = true } });
}
