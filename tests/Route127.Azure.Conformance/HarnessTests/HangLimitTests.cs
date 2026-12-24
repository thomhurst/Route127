using Route127.Azure.Conformance.Harness;
using Route127.Tests.Shared;

namespace Route127.Azure.Conformance.HarnessTests;

/// <summary>Checks that a test that hangs ends, and that its waits end first, so that the failure names one of them.</summary>
public sealed class HangLimitTests
{
    [Test]
    public async Task A_test_without_its_own_limit_has_the_limit_of_the_assembly() =>
        await Assert.That(TestContext.Current!.Metadata.TestDetails.Timeout).IsEqualTo(TimeSpan.FromMilliseconds(HangingTest.Limit));

    [Test]
    public async Task A_wait_ends_before_the_test_times_out() =>
        await Assert.That(TestWait.Limit).IsLessThan(TimeSpan.FromMilliseconds(HangingTest.Limit));
}
