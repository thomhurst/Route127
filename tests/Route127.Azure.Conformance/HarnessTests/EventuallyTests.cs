using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.HarnessTests;

public sealed class EventuallyTests
{
    [Test]
    public async Task It_returns_the_first_value_that_meets_the_condition(CancellationToken ct)
    {
        var observations = 0;

        var value = await Eventually.AssertAsync(_ => Task.FromResult(++observations), count => count >= 3, ct);

        await Assert.That(value).IsEqualTo(3);
        await Assert.That(observations).IsEqualTo(3);
    }

    [Test]
    public async Task It_reports_the_last_value_at_the_deadline(CancellationToken ct)
    {
        string[] last = [];

        var exception = await Assert.That(async () => await Eventually.AssertAsync(
                _ => Task.FromResult(last = [.. last, "x"]), values => values.Length > 1000, ct, TimeSpan.FromMilliseconds(250)))
            .Throws<TimeoutException>();

        await Assert.That(exception!.Message).Contains("values => values.Length > 1000");
        await Assert.That(exception.Message).EndsWith($"The last observed value was [{string.Join(", ", last.Select(_ => "\"x\""))}].");
    }

    [Test]
    public async Task The_deadline_ends_an_observation_that_hangs(CancellationToken ct) =>
        await Assert.That(async () => await Eventually.AssertAsync(
                async token =>
                {
                    await Task.Delay(Timeout.Infinite, token);
                    return true;
                },
                done => done,
                ct,
                TimeSpan.FromMilliseconds(50)))
            .Throws<TimeoutException>()
            .WithMessageContaining("the first observation did not finish");

    [Test]
    public async Task An_exception_from_the_observation_ends_the_wait(CancellationToken ct) =>
        await Assert.That(async () => await Eventually.AssertAsync<bool>(
                _ => throw new InvalidOperationException("broken"), done => done, ct))
            .Throws<InvalidOperationException>()
            .WithMessage("broken");

    [Test]
    public async Task Cancelling_the_test_is_not_reported_as_a_missed_deadline() =>
        await Assert.That(async () => await Eventually.AssertAsync(
                _ => Task.FromResult(false), done => done, new CancellationToken(canceled: true)))
            .Throws<OperationCanceledException>();

    [Test]
    public async Task The_deadline_names_a_task_that_does_not_complete(CancellationToken ct)
    {
        var signal = new TaskCompletionSource();

        await Assert.That(async () => await Eventually.CompletesAsync(signal.Task, ct, TimeSpan.FromMilliseconds(50)))
            .Throws<TimeoutException>()
            .WithMessage("`signal.Task` did not complete within 00:00:00.0500000.");
    }

    [Test]
    public async Task The_exception_of_a_task_is_not_reported_as_a_missed_deadline(CancellationToken ct) =>
        await Assert.That(async () => await Eventually.CompletesAsync(Task.FromException(new TimeoutException("broken")), ct))
            .Throws<TimeoutException>()
            .WithMessage("broken");
}
