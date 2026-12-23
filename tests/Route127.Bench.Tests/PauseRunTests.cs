using Route127.Bench.Footprint;

namespace Route127.Bench.Tests;

public class PauseRunTests
{
    private const string Line = "info: Route127.Azure.Broker[16] Gave memory back after a load peak, which stopped the server for 12.3 ms.\n";

    [Test]
    public async Task Duration_comes_from_the_log_of_the_server()
    {
        var metric = PauseRun.ToPause(PauseRun.FindPauses($"The server is starting.\n{Line}The server is stopping.\n"));

        await Assert.That(metric.Value).IsEqualTo(12.3);
        await Assert.That(metric.Note).IsNull();
    }

    [Test]
    [Arguments(0)]
    [Arguments(2)]
    public async Task Any_other_number_of_collections_gives_null_and_a_note(int collections)
    {
        var metric = PauseRun.ToPause(PauseRun.FindPauses(string.Concat(Enumerable.Repeat(Line, collections))));

        await Assert.That(metric.Value).IsNull();
        await Assert.That(metric.Note).IsEqualTo($"The server logged {collections} collections instead of one.");
    }
}
