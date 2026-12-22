using Route127.Bench.Footprint;

namespace Route127.Bench.Tests;

public class FootprintRunTests
{
    [Test]
    public async Task No_usable_start_gives_null_and_a_note_instead_of_a_number()
    {
        // What is left when the probe discarded every start.
        var metrics = FootprintRun.Summarise("process-start", [], minimumRuns: 30).ToArray();

        await Assert.That(metrics.Select(metric => metric.Name)).IsEquivalentTo(["process-start-p50", "process-start-p95"]);
        foreach (var metric in metrics)
        {
            await Assert.That(metric.Value).IsNull();
            await Assert.That(metric.Note).IsEqualTo("From 0 runs. A usable result needs at least 30.");
        }
    }

    [Test]
    public async Task Too_few_starts_give_a_number_with_a_note()
    {
        var metrics = FootprintRun.Summarise("process-start", [3, 1, 2], minimumRuns: 30).ToArray();

        await Assert.That(metrics[0].Value).IsEqualTo(2);
        await Assert.That(metrics[1].Value).IsEqualTo(3);
        await Assert.That(metrics[0].Note).IsEqualTo("From 3 runs. A usable result needs at least 30.");
    }
}
