using System.Diagnostics;
using Route127.Bench.Common;

namespace Route127.Bench.Tests;

/// <summary>Runs the tools as a user does, against an image of the sample server.</summary>
[NotInParallel]
public class ContainerTests
{
    private static readonly string Image = $"route127-bench-sample:{Guid.NewGuid():N}";
    private static bool _built;

    [Before(Class)]
    public static async Task BuildImageAsync()
    {
        if (await Docker.TryRunAsync(["version"], CancellationToken.None) is null)
        {
            // CI must never pass without these tests.
            if (Environment.GetEnvironmentVariable("CI") is not null)
            {
                throw new InvalidOperationException("Docker is not available.");
            }

            return;
        }

        await Docker.RunAsync(["build", "--quiet", "--tag", Image, AppContext.BaseDirectory], CancellationToken.None);
        _built = true;
    }

    [After(Class)]
    public static async Task RemoveImageAsync()
    {
        if (_built)
        {
            await Docker.RunAsync(["image", "rm", Image], CancellationToken.None);
        }
    }

    [Before(Test)]
    public void RequireDocker() => Skip.Unless(_built, "Docker is not available.");

    [Test]
    public async Task Footprint_measures_every_row()
    {
        var result = await RunToolAsync(
            "Footprint", "measure", "--image", Image, "--process-runs", "2", "--container-runs", "2", "--idle-runs", "2",
            "--connections", "20", "--messages", "500", "--settle", "0", "--drain-settle", "0");

        await Assert.That(result.Metrics.Select(metric => metric.Name)).IsEquivalentTo(
        [
            "binary-size", "image-size-compressed", "image-size-uncompressed",
            "process-start-p50", "process-start-p95", "container-start-p50", "container-start-p95",
            "memory-idle-rss", "memory-idle-cgroup", "memory-connections-rss", "memory-connections-cgroup",
            "memory-messages-rss", "memory-messages-cgroup", "memory-drained-rss", "memory-drained-cgroup",
        ]);
        await Assert.That(result.Metrics.Where(metric => metric.Value is null or <= 0 && !HasNoUsableStart(metric))).IsEmpty();
        await Assert.That(result.Parameters["entity"]).IsEqualTo("bench-queue");
        await AssertCompleteAsync(result.Environment);
    }

    [Test]
    public async Task Footprint_reports_null_for_what_the_server_cannot_do()
    {
        var result = await RunToolAsync(
            "Footprint", "measure", "--image", Image, "--process-runs", "1", "--container-runs", "1", "--idle-runs", "1",
            "--settle", "0", "--drain-settle", "0", "--server-env", "SAMPLE_AMQP=false");

        var missing = result.Metrics.Where(metric => metric.Value is null && !HasNoUsableStart(metric)).ToArray();
        await Assert.That(missing.Select(metric => metric.Name)).IsEquivalentTo(
        [
            "memory-connections-rss", "memory-connections-cgroup", "memory-messages-rss",
            "memory-messages-cgroup", "memory-drained-rss", "memory-drained-cgroup",
        ]);
        await Assert.That(missing.All(metric => metric.Note!.StartsWith("Needs AMQP", StringComparison.Ordinal))).IsTrue();
    }

    [Test]
    public async Task Pause_measures_memory_and_requests_of_a_server_that_logs_no_collection()
    {
        var result = await RunToolAsync(
            "Footprint", "pause", "--image", Image, "--messages", "500", "--keep", "100", "--drain-settle", "0");

        await Assert.That(result.Metrics.Select(metric => metric.Name)).IsEquivalentTo(
        [
            "pause", "longest-request", "memory-before-rss", "memory-before-cgroup", "memory-after-rss", "memory-after-cgroup",
        ]);
        await Assert.That(result.Metrics[0].Value).IsNull();
        await Assert.That(result.Metrics.Skip(1).Where(metric => metric.Value is null or <= 0)).IsEmpty();
        await Assert.That(result.Parameters["keptMessages"]).IsEqualTo("100");
        await AssertCompleteAsync(result.Environment);
    }

    [Test]
    public async Task An_empty_label_counts_as_a_missing_one()
    {
        var image = $"route127-bench-labels:{Guid.NewGuid():N}";
        await Docker.RunAsync(
            ["build", "--quiet", "--tag", image, "--label", $"{Docker.DotnetVersionLabel}=", "--label", $"{Docker.GcModeLabel}=", AppContext.BaseDirectory],
            CancellationToken.None);
        try
        {
            var facts = await Docker.InspectImageAsync(image, CancellationToken.None);

            // The base image sets the variable DOTNET_VERSION, which is the fallback.
            await Assert.That(facts.DotnetVersion).StartsWith("11.0.");
            await Assert.That(facts.GcMode).IsNull();
        }
        finally
        {
            await Docker.RunAsync(["image", "rm", image], CancellationToken.None);
        }
    }

    [Test]
    public async Task Load_runs_the_client_in_a_second_container()
    {
        var result = await RunToolAsync(
            "Load", "soak", "--image", Image, "--preset", "peek-lock-complete", "--duration", "1", "--warm-up", "0");

        await Assert.That(result.Failure).IsNull();
        await Assert.That(result.ServerMode).IsEqualTo(ServerModes.ContainerJit);
        await Assert.That(result.MemorySamples![0].ServerRssBytes!.Value).IsGreaterThan(0);
        await Assert.That(result.MemorySamples![0].ServerCgroupBytes!.Value).IsGreaterThan(0);
        await AssertCompleteAsync(result.Environment);
    }

    [Test]
    public async Task Load_gives_each_container_the_chosen_CPUs()
    {
        var result = await RunToolAsync(
            "Load", "throughput", "--image", Image, "--preset", "peek-lock-complete", "--messages", "10", "--warm-up", "0", "--client-cpuset", "0");

        await Assert.That(result.Parameters["clientCpuSet"]).IsEqualTo("0");
        await Assert.That(result.Environment.CpuCount).IsEqualTo(1);

        // Docker refuses a CPU that does not exist, so it has got the option for the server.
        var exception = await Assert.That(() => RunToolAsync(
            "Load", "throughput", "--image", Image, "--preset", "peek-lock-complete", "--messages", "10", "--warm-up", "0", "--server-cpuset", "9999")).Throws<InvalidOperationException>();
        await Assert.That(exception!.Message).Contains("9999");
    }

    [Test]
    public async Task Load_says_that_a_server_without_AMQP_is_not_supported()
    {
        var exception = await Assert.That(() => RunToolAsync(
            "Load", "throughput", "--image", Image, "--preset", "send-single", "--duration", "1", "--warm-up", "0",
            "--server-env", "SAMPLE_AMQP=false")).Throws<InvalidOperationException>();

        await Assert.That(exception!.Message).Contains("exit code 3").And.Contains("nothing speaks AMQP");
    }

    // On a busy machine the probe can discard every process start, and then the result says so.
    private static bool HasNoUsableStart(Metric metric) =>
        metric is { Name: "process-start-p50" or "process-start-p95", Value: null }
        && metric.Note?.StartsWith("From 0 runs.", StringComparison.Ordinal) == true;

    private static async Task AssertCompleteAsync(EnvironmentFacts facts)
    {
        // ServerEnvironment is null because the run adds no variables.
        var missing = typeof(EnvironmentFacts).GetProperties()
            .Where(property => property.GetMethod!.IsPublic && !property.GetMethod.IsStatic && property.GetValue(facts) is null)
            .Select(property => property.Name);
        await Assert.That(missing).IsEquivalentTo([nameof(EnvironmentFacts.ServerEnvironment)]);
    }

    private static async Task<BenchResult> RunToolAsync(string tool, params string[] arguments)
    {
        var output = Path.GetTempFileName();
        try
        {
            using var process = Process.Start(new ProcessStartInfo(
                "dotnet",
                [Path.Combine(AppContext.BaseDirectory, $"Route127.Bench.{tool}.dll"), .. arguments, "--output", output])
            {
                RedirectStandardError = true,
                RedirectStandardOutput = true,
            })!;
            var standardOutput = process.StandardOutput.ReadToEndAsync();
            var error = await process.StandardError.ReadToEndAsync();
            await standardOutput;
            await process.WaitForExitAsync();
            return process.ExitCode == 0
                ? BenchResult.Read(output)
                : throw new InvalidOperationException($"The tool failed with exit code {process.ExitCode}: {error}");
        }
        finally
        {
            File.Delete(output);
        }
    }
}
