using Route127.Bench.Common;
using Route127.Bench.Footprint;

namespace Route127.Bench.Tests;

public class FootprintBudgetsTests
{
    private static readonly FootprintBudget Stored = new(10_000_000, 12_000_000, 20_000_000, "madvise");

    [Test]
    [Arguments("binary-size", 10_200_000, true)]
    [Arguments("binary-size", 10_200_001, false)]
    [Arguments("image-size-compressed", 12_240_000, true)]
    [Arguments("image-size-compressed", 12_240_001, false)]
    [Arguments("memory-idle-rss", 22_000_000, true)]
    [Arguments("memory-idle-rss", 22_000_001, false)]
    public async Task Only_a_value_above_its_margin_fails(string metric, long measured, bool passes)
    {
        var check = Budgets().Check(Result((metric, measured)));

        await Assert.That(check.Passed).IsEqualTo(passes);
        await Assert.That(check.Comparisons.Where(comparison => comparison.IsFailure).Select(comparison => comparison.Metric))
            .IsEquivalentTo(passes ? Array.Empty<string>() : [metric]);
        await Assert.That(check.Format().Contains("FAILED", StringComparison.Ordinal)).IsEqualTo(!passes);
    }

    [Test]
    public async Task A_much_smaller_value_passes_and_asks_for_a_lower_stored_value()
    {
        var check = Budgets().Check(Result(("binary-size", 9_000_000)));

        await Assert.That(check.Passed).IsTrue();
        await Assert.That(check.Format()).Contains("Lower the stored value").And.Contains("\"binarySize\": 9000000");
    }

    [Test]
    public async Task Memory_with_another_huge_page_setting_is_not_compared_and_says_so()
    {
        var check = Budgets().Check(Result("always", ("memory-idle-rss", 45_000_000)));

        await Assert.That(check.Passed).IsTrue();
        await Assert.That(check.Format()).Contains("Not compared").And.Contains("'always'");
    }

    [Test]
    public async Task Sizes_are_compared_with_another_huge_page_setting()
    {
        await Assert.That(Budgets().Check(Result("always", ("binary-size", 11_000_000))).Passed).IsFalse();
    }

    [Test]
    public async Task An_architecture_without_stored_values_fails_and_shows_the_values_to_store()
    {
        var check = new FootprintBudgets { ["arm64"] = Stored }.Check(Result());

        await Assert.That(check.Passed).IsFalse();
        await Assert.That(check.Format()).Contains("\"x64\"").And.Contains("\"memoryIdle\": 20000000");
    }

    [Test]
    [Arguments("binary-size")]
    [Arguments("image-size-compressed")]
    [Arguments("memory-idle-rss")]
    public async Task A_value_that_was_not_measured_is_an_error(string metric)
    {
        var exception = await Assert.That(() => Budgets().Check(Result((metric, null)))).Throws<InvalidDataException>();

        await Assert.That(exception!.Message).Contains(metric).And.Contains("The reason.");
    }

    [Test]
    public async Task A_failed_run_is_an_error()
    {
        await Assert.That(() => Budgets().Check(Result() with { Failure = "It stopped." })).Throws<InvalidDataException>();
    }

    [Test]
    public async Task A_server_with_other_environment_variables_is_an_error()
    {
        var result = Result();
        result = result with { Environment = result.Environment with { ServerEnvironment = "GLIBC_TUNABLES=" } };

        await Assert.That(() => Budgets().Check(result)).Throws<InvalidDataException>();
    }

    [Test]
    public async Task Updating_one_architecture_keeps_the_other()
    {
        var path = Path.GetTempFileName();
        try
        {
            var budgets = new FootprintBudgets { ["arm64"] = Stored, ["x64"] = Stored };
            budgets.Set(Result(("binary-size", 9_000_000)));
            budgets.Write(path);

            var read = FootprintBudgets.Read(path);
            await Assert.That(read["arm64"]).IsEqualTo(Stored);
            await Assert.That(read["x64"]).IsEqualTo(Stored with { BinarySize = 9_000_000 });
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Test]
    public async Task A_file_that_lacks_a_value_is_an_error()
    {
        var path = Path.GetTempFileName();
        try
        {
            await File.WriteAllTextAsync(path, """{ "x64": { "binarySize": 1, "imageSizeCompressed": 1, "transparentHugePages": "madvise" } }""");

            await Assert.That(() => FootprintBudgets.Read(path)).Throws<InvalidDataException>();
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Test]
    public async Task The_command_fails_for_a_larger_value_until_it_is_stored()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var budgets = Path.Combine(directory.FullName, "budgets.json");
            var result = Path.Combine(directory.FullName, "result.json");
            Budgets().Write(budgets);
            Result(("binary-size", 11_000_000)).Write(result);
            string[] check = ["check", "--result", result, "--budgets", budgets];

            await Assert.That(await Program.Main(check)).IsEqualTo(1);
            await Assert.That(await Program.Main([.. check, "--update"])).IsEqualTo(0);
            await Assert.That(FootprintBudgets.Read(budgets)["x64"]).IsEqualTo(Stored with { BinarySize = 11_000_000 });
            await Assert.That(await Program.Main(check)).IsEqualTo(0);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Test]
    public async Task The_idle_memory_is_the_median_of_the_servers()
    {
        MemoryRow[] rows = [Row(20, 9), Row(29, 12), Row(21, 8)];

        await Assert.That(FootprintRun.MedianOf(rows)).IsEqualTo(Row(21, 9));
        await Assert.That(FootprintRun.MedianOf([.. rows, Row(20, null)]).CgroupBytes).IsNull();

        static MemoryRow Row(long rss, long? cgroup) => new("memory-idle", rss, cgroup, null);
    }

    private static FootprintBudgets Budgets() => new() { ["x64"] = Stored };

    private static BenchResult Result(params (string Name, long? Value)[] changes) => Result("madvise", changes);

    /// <summary>A result that is equal to the stored values, except for the changes.</summary>
    private static BenchResult Result(string hugePages, params (string Name, long? Value)[] changes)
    {
        var values = new Dictionary<string, long?>
        {
            ["binary-size"] = Stored.BinarySize,
            ["image-size-compressed"] = Stored.ImageSizeCompressed,
            ["memory-idle-rss"] = Stored.MemoryIdle,
        };
        foreach (var (name, value) in changes)
        {
            values[name] = value;
        }

        return new BenchResult
        {
            SchemaVersion = BenchResult.CurrentSchemaVersion,
            Tool = "footprint",
            Scenario = "footprint",
            ServerMode = ServerModes.ContainerNativeAot,
            StartedAt = DateTimeOffset.UnixEpoch,
            Failure = null,
            Environment = new EnvironmentFacts { Architecture = "x64", TransparentHugePages = hugePages },
            Parameters = new(StringComparer.Ordinal),
            Metrics = [.. values.Select(item => new Metric(item.Key, "bytes", item.Value, Better.Lower, item.Value is null ? "The reason." : null))],
        };
    }
}
