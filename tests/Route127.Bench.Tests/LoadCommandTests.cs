using Route127.Bench.Common;

namespace Route127.Bench.Tests;

/// <summary>Runs the command line of the load tool in this process.</summary>
public class LoadCommandTests
{
    [Test]
    public async Task In_process_writes_a_result_that_names_the_client_and_the_mode()
    {
        var output = Path.GetTempFileName();
        try
        {
            var exitCode = await RunAsync("--in-process", "--preset", "peek-lock-complete", "--messages", "100", "--warm-up", "0", "--output", output);

            await Assert.That(exitCode).IsEqualTo(0);
            var result = BenchResult.Read(output);
            await Assert.That(result.Failure).IsNull();
            await Assert.That(result.ServerMode).IsEqualTo(ServerModes.InProcessJit);
            await Assert.That(result.Parameters["client"]).IsEqualTo("raw");
            await Assert.That(result.Environment.ServerGcMode).IsEqualTo(result.Environment.ToolGcMode);

            // One process has one CPU time, so the result has to say what it covers.
            var toolCpu = result.Metrics.Single(metric => metric.Name == "tool-cpu");
            await Assert.That(toolCpu.Note!).Contains("Includes the server");
            await Assert.That(result.Metrics.Single(metric => metric.Name == "server-cpu").Value).IsNull();
        }
        finally
        {
            File.Delete(output);
        }
    }

    [Test]
    [Arguments("--client", "sdk")]
    [Arguments("--server-memory", "1g")]
    [Arguments("--target", "Endpoint=sb://localhost")]
    public async Task In_process_refuses_options_that_it_cannot_use(string option, string value)
    {
        await Assert.That(await RunAsync("--in-process", "--preset", "send-single", "--output", "unused.json", option, value)).IsEqualTo(1);
    }

    [Test]
    public async Task In_process_creates_a_queue_for_each_client()
    {
        var output = Path.GetTempFileName();
        try
        {
            var exitCode = await RunAsync(
                "--in-process", "--preset", "peek-lock-complete", "--clients", "4", "--queues", "4", "--messages", "100", "--warm-up", "0", "--output", output);

            await Assert.That(exitCode).IsEqualTo(0);
            var result = BenchResult.Read(output);
            await Assert.That(result.Failure).IsNull();
            await Assert.That(result.Parameters["queues"]).IsEqualTo("4");
        }
        finally
        {
            File.Delete(output);
        }
    }

    [Test]
    [Arguments("send-single", "--clients", "2")]
    [Arguments("sessions", "--clients", "3")]
    [Arguments("fan-out-10", "--clients", "3")]
    public async Task Several_queues_need_as_many_clients_and_a_plain_queue(string preset, params string[] options)
    {
        await Assert.That(await RunAsync(["--target", "Endpoint=sb://localhost", "--preset", preset, "--queues", "3", "--output", "unused.json", .. options])).IsEqualTo(1);
    }

    [Test]
    [Arguments("--in-process")]
    [Arguments("--target", "Endpoint=sb://localhost")]
    public async Task Held_messages_need_a_new_server(params string[] options)
    {
        await Assert.That(await RunAsync(["--preset", "send-single", "--output", "unused.json", "--held", "1", .. options])).IsEqualTo(1);
    }

    [Test]
    [Arguments("--in-process", "--server-cpuset")]
    [Arguments("--in-process", "--client-cpuset")]
    [Arguments("--target=Endpoint=sb://localhost", "--server-cpuset")]
    public async Task Chosen_CPUs_need_the_containers(string target, string option)
    {
        await Assert.That(await RunAsync(target, "--preset", "send-single", "--output", "unused.json", option, "0")).IsEqualTo(1);
    }

    [Test]
    [Arguments("--in-process")]
    [Arguments("--image", "unused", "--client", "raw")]
    public async Task The_raw_client_refuses_a_preset_that_it_does_not_have(params string[] options)
    {
        // 3 means that something is not supported.
        await Assert.That(await RunAsync(["--preset", "processor", "--output", "unused.json", .. options])).IsEqualTo(3);
    }

    [Test]
    public async Task Results_of_different_clients_are_not_compared()
    {
        var sdk = ResultWith("sdk");
        var raw = ResultWith("raw");

        await Assert.That(() => ResultComparer.Compare([sdk], [raw])).Throws<InvalidDataException>().WithMessageContaining("no runs in common");
    }

    [Test]
    [Arguments(0.7, 1)]
    [Arguments(1.0, 0)]
    public async Task Compare_fails_when_the_candidate_is_slower_than_the_limit(double factor, int expected)
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            string[] sides = [Path.Combine(directory.FullName, "base"), Path.Combine(directory.FullName, "candidate")];
            for (var round = 0; round < 5; round++)
            {
                ResultWith("raw", 100 + round).Write(Path.Combine(sides[0], $"{round}.json"));
                ResultWith("raw", (100 + round) * factor).Write(Path.Combine(sides[1], $"{round}.json"));
            }

            await Assert.That(await Load.Program.Main(["compare", .. sides, "--fail-above", "10"])).IsEqualTo(expected);

            // Without a limit the command only reports.
            await Assert.That(await Load.Program.Main(["compare", .. sides])).IsEqualTo(0);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static BenchResult ResultWith(string client, double throughput = 1) => new()
    {
        SchemaVersion = BenchResult.CurrentSchemaVersion,
        Tool = "load",
        Scenario = "throughput/send-single",
        ServerMode = ServerModes.ContainerNativeAot,
        StartedAt = DateTimeOffset.UnixEpoch,
        Failure = null,
        Environment = new EnvironmentFacts(),
        Parameters = new(StringComparer.Ordinal) { ["client"] = client },
        Metrics = [new Metric("throughput", "messages/s", throughput, Better.Higher)],
    };

    private static Task<int> RunAsync(params string[] arguments) => Load.Program.Main(["throughput", .. arguments]);
}
