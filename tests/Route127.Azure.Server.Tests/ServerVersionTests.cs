namespace Route127.Azure.Server.Tests;

public class ServerVersionTests
{
    [Test]
    [Arguments("1.2.3-rc.1+0123abc", "1.2.3-rc.1", "0123abc")]
    [Arguments("0.1.0-dev", "0.1.0-dev", "unknown")]
    [Arguments(null, "unknown", "unknown")]
    public async Task Splits_the_version_and_the_commit(string? informationalVersion, string version, string commit)
    {
        await Assert.That(ServerVersion.Parse(informationalVersion)).IsEqualTo((version, commit));
    }
}
