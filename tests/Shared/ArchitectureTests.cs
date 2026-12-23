namespace Route127.Tests.Shared;

/// <summary>Runs in every test project, against the library or executable that the project tests.</summary>
public class ArchitectureTests
{
    [Test]
    public async Task Reads_the_time_only_through_a_TimeProvider()
    {
        using var assembly = LibraryUnderTest.Open();

        await Assert.That(ArchitectureRules.FindClockReads(assembly)).IsEmpty();
    }

    [Test]
    public async Task Library_has_no_process_access_or_mutable_static_state()
    {
        using var assembly = LibraryUnderTest.Open();

        await Assert.That(ArchitectureRules.FindProcessAccessAndStaticState(assembly)).IsEmpty();
    }

    [Test]
    public async Task Every_log_event_has_an_id_of_its_own()
    {
        using var assembly = LibraryUnderTest.Open();

        await Assert.That(ArchitectureRules.FindLogEventsWithoutOwnId(assembly)).IsEmpty();
    }
}
