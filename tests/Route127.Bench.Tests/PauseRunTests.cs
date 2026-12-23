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

    [Test]
    [Arguments(24.7, 2.5, true)]
    [Arguments(12.6, 2.5, true)]
    [Arguments(12.4, 2.5, false)]
    [Arguments(23.0, 34.8, false)]
    [Arguments(23.0, null, false)]
    [Arguments(null, 2.5, false)]
    public async Task Wait_that_the_collection_does_not_explain_has_a_note(double? longest, double? pause, bool hasNote)
    {
        var metric = PauseRun.ToLongestRequest(new MemoryRow("memory-after", null, null, null, longest), pause);

        await Assert.That(metric.Value).IsEqualTo(longest);
        await Assert.That(metric.Note is not null).IsEqualTo(hasNote);
    }

    [Test]
    public async Task Wait_keeps_the_note_of_its_row()
    {
        var metric = PauseRun.ToLongestRequest(new MemoryRow("memory-after", null, null, "Needs AMQP."), 2.5);

        await Assert.That(metric.Note).IsEqualTo("Needs AMQP.");
    }

    [Test]
    [Arguments("", true)]
    [Arguments("--keep 0", true)]
    [Arguments("--keep -1", false)]
    [Arguments("--keep 99999", true)]
    [Arguments("--keep 100000", false)]
    [Arguments("--messages 500 --keep 499", true)]
    [Arguments("--messages 500 --keep 500", false)]
    public async Task Kept_messages_must_be_fewer_than_the_messages(string options, bool isValid)
    {
        string[] arguments = ["--image", "unused", "--output", "unused.json", .. options.Split(' ', StringSplitOptions.RemoveEmptyEntries)];

        var errors = Program.CreatePauseCommand().Parse(arguments).Errors.Select(error => error.Message);

        await Assert.That(string.Join('\n', errors)).IsEqualTo(isValid ? "" : "--keep must not be negative, and must be less than --messages.");
    }
}
