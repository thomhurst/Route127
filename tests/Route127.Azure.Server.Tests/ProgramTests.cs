namespace Route127.Azure.Server.Tests;

public class ProgramTests
{
    [Test]
    public async Task Main_returns_success()
    {
        await Assert.That(Program.Main()).IsEqualTo(0);
    }
}
