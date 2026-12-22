namespace Route127.Azure.Server.Tests;

public class ProgramTests
{
    [Test]
    [Arguments("unknown")]
    [Arguments("healthcheck", "extra")]
    public async Task Unknown_arguments_return_a_failure(params string[] args)
    {
        await Assert.That(await Program.Main(args)).IsNotEqualTo(0);
    }
}
