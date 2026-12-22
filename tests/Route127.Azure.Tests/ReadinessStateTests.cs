namespace Route127.Azure.Tests;

public class ReadinessStateTests
{
    [Test]
    public async Task Is_ready_only_between_ready_and_stopping()
    {
        var readiness = new ReadinessState();
        await Assert.That(readiness.IsReady).IsFalse();

        readiness.SetReady();
        await Assert.That(readiness.IsReady).IsTrue();

        readiness.SetStopping();
        await Assert.That(readiness.IsReady).IsFalse();
    }

    [Test]
    public async Task Does_not_become_ready_after_stopping()
    {
        var readiness = new ReadinessState();

        readiness.SetStopping();
        readiness.SetReady();

        await Assert.That(readiness.IsReady).IsFalse();
    }
}
