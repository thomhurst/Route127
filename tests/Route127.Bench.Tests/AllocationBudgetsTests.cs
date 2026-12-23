using Route127.Bench.Common;
using Route127.Bench.Micro;

namespace Route127.Bench.Tests;

public class AllocationBudgetsTests
{
    [Test]
    public async Task Equal_values_have_no_differences()
    {
        await Assert.That(Budgets(("Send", 88)).Compare(Budgets(("Send", 88)))).IsEmpty();
    }

    [Test]
    [Arguments(88, 89, true)]
    [Arguments(0, 1, true)]
    [Arguments(88, 87, false)]
    public async Task Only_an_increase_is_a_failure(double budget, double measured, bool isFailure)
    {
        var difference = Budgets(("Send", budget)).Compare(Budgets(("Send", measured))).Single();

        await Assert.That(difference).IsEqualTo(new AllocationDifference(ServerModes.InProcessJit, "Send", budget, measured));
        await Assert.That(difference.IsFailure).IsEqualTo(isFailure);
    }

    [Test]
    public async Task A_benchmark_without_a_budget_is_a_failure()
    {
        var difference = Budgets(("Send", 88)).Compare(Budgets(("Send", 88), ("Settle", 0))).Single();

        await Assert.That(difference).IsEqualTo(new AllocationDifference(ServerModes.InProcessJit, "Settle", null, 0));
        await Assert.That(difference.IsFailure).IsTrue();
    }

    [Test]
    public async Task A_budget_without_its_benchmark_is_a_failure()
    {
        var difference = Budgets(("Send", 88), ("Settle", 0)).Compare(Budgets(("Send", 88))).Single();

        await Assert.That(difference).IsEqualTo(new AllocationDifference(ServerModes.InProcessJit, "Settle", 0, null));
        await Assert.That(difference.IsFailure).IsTrue();
    }

    [Test]
    public async Task A_runtime_that_did_not_run_is_a_failure()
    {
        var budgets = Budgets(("Send", 88));
        budgets.Add(ServerModes.InProcessNativeAot, new() { ["Send"] = 88 });

        var difference = budgets.Compare(Budgets(("Send", 88))).Single();

        await Assert.That(difference).IsEqualTo(new AllocationDifference(ServerModes.InProcessNativeAot, "Send", 88, null));
        await Assert.That(difference.IsFailure).IsTrue();
    }

    [Test]
    public async Task Takes_only_the_allocations_from_the_results()
    {
        var budgets = AllocationBudgets.From([CreateResult(new Metric("Send/mean", "ns", 12.5, Better.Lower), new Metric("Send/allocated", "bytes/op", 88, Better.Lower))]);

        await Assert.That(budgets.Compare(Budgets(("Send", 88)))).IsEmpty();
    }

    [Test]
    public async Task A_value_that_was_not_measured_cannot_be_a_budget()
    {
        await Assert.That(() => AllocationBudgets.From([CreateResult(new Metric("Send/allocated", "bytes/op", null, Better.Lower))]))
            .Throws<InvalidDataException>();
    }

    [Test]
    public async Task A_written_file_reads_back_the_same()
    {
        var path = Path.GetTempFileName();
        try
        {
            Budgets(("Send", 88), ("Settle", 0)).Write(path);

            await Assert.That(AllocationBudgets.Read(path).Compare(Budgets(("Send", 88), ("Settle", 0)))).IsEmpty();
        }
        finally
        {
            File.Delete(path);
        }
    }

    private static AllocationBudgets Budgets(params (string Name, double Bytes)[] values)
    {
        var budgets = new AllocationBudgets();
        budgets.Add(ServerModes.InProcessJit, new(values.ToDictionary(item => item.Name, item => item.Bytes)));
        return budgets;
    }

    private static BenchResult CreateResult(params Metric[] metrics) => new()
    {
        SchemaVersion = BenchResult.CurrentSchemaVersion,
        Tool = "micro",
        Scenario = "micro",
        ServerMode = ServerModes.InProcessJit,
        StartedAt = DateTimeOffset.UnixEpoch,
        Failure = null,
        Environment = EnvironmentFacts.ReadLocal(),
        Parameters = new(StringComparer.Ordinal),
        Metrics = metrics,
    };
}
