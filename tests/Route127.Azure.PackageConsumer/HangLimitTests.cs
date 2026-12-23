using Route127.Azure.PackageConsumer;

[assembly: Timeout(HangLimitTests.Milliseconds)]

namespace Route127.Azure.PackageConsumer;

/// <summary>
/// The limit of every test here and in Route127.Azure.ContainerPackageConsumer, which only stops a test that hangs. It is the
/// one of <c>tests/Shared/HangLimit.cs</c>, which these projects do not get.
/// </summary>
public class HangLimitTests
{
    /// <summary>test.sh ends at the first project that fails, so the CI job of 15 minutes waits for one hang at most.</summary>
    internal const int Milliseconds = 5 * 60_000;

    [Test]
    public async Task A_test_without_its_own_limit_has_the_limit_of_the_assembly() =>
        await Assert.That(TestContext.Current!.Metadata.TestDetails.Timeout).IsEqualTo(TimeSpan.FromMilliseconds(Milliseconds));
}
