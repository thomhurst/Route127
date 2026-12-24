namespace Route127.Tests.Shared;

public class TestWaitTests
{
    [Test]
    [Arguments(300, 0, 270)]
    [Arguments(300, 100, 170)]
    [Arguments(60, 10, 20)]
    // A test that has used up its time still gets a limit that every client accepts.
    [Arguments(300, 270, 1)]
    [Arguments(300, 1000, 1)]
    public async Task A_wait_ends_before_the_test_times_out(int timeout, int elapsed, int expected) =>
        await Assert.That(TestWait.GetLimit(TimeSpan.FromSeconds(timeout), TimeSpan.FromSeconds(elapsed))).IsEqualTo(TimeSpan.FromSeconds(expected));

    [Test]
    public async Task The_start_of_the_test_is_known_when_it_runs() =>
        await Assert.That(TestContext.Current!.Execution.TestStart).IsNotNull();

    [Test]
    public async Task An_inner_wait_ends_first()
    {
        var outer = TestWait.Limit;
        await Assert.That(TestWait.GetLimitBefore(TimeSpan.FromSeconds(10))).IsLessThanOrEqualTo(outer - TimeSpan.FromSeconds(10));
    }
}
