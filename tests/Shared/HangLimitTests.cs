namespace Route127.Tests.Shared;

/// <summary>Checks that the limit of <see cref="HangLimitAttribute"/> applies in each test project.</summary>
public class HangLimitTests
{
    [Test]
    public async Task A_test_without_its_own_limit_has_the_limit_of_the_assembly() =>
        await Assert.That(TestContext.Current!.Metadata.TestDetails.Timeout).IsEqualTo(TimeSpan.FromMilliseconds(HangLimitAttribute.Milliseconds));

    [Test]
    [Timeout(60_000)]
    public async Task A_test_can_have_its_own_limit(CancellationToken cancellationToken) =>
        await Assert.That(TestContext.Current!.Metadata.TestDetails.Timeout).IsEqualTo(TimeSpan.FromMinutes(1));
}
