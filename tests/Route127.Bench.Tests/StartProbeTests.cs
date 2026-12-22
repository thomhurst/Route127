using Microsoft.Extensions.Time.Testing;
using Route127.Bench.Footprint;

namespace Route127.Bench.Tests;

public class StartProbeTests
{
    [Test]
    public async Task The_start_is_the_last_look_that_did_not_see_the_process()
    {
        var time = new FakeTimeProvider();
        var before = time.GetTimestamp();
        var looks = 0;

        // Each look takes 0.2 ms, and the third one finds the process.
        var (processId, start, uncertainty) = StartProbe.WaitForStart(
            () =>
            {
                time.Advance(TimeSpan.FromMilliseconds(0.2));
                return ++looks == 3 ? "42" : null;
            },
            before,
            time,
            CancellationToken.None);

        await Assert.That(processId).IsEqualTo("42");
        await Assert.That(time.GetElapsedTime(before, start)).IsEqualTo(TimeSpan.FromMilliseconds(0.2));
        await Assert.That(uncertainty).IsEqualTo(TimeSpan.FromMilliseconds(0.4));
        await Assert.That(uncertainty).IsLessThan(StartProbe.MaximumUncertainty);
    }

    [Test]
    public async Task A_pause_of_the_probe_while_the_server_starts_makes_the_start_uncertain()
    {
        var time = new FakeTimeProvider();
        var looks = 0;

        // The probe does not get the CPU for 20 ms, and the server is running when it looks again.
        var (_, _, uncertainty) = StartProbe.WaitForStart(
            () =>
            {
                if (++looks == 1)
                {
                    return null;
                }

                time.Advance(TimeSpan.FromMilliseconds(20));
                return "42";
            },
            time.GetTimestamp(),
            time,
            CancellationToken.None);

        await Assert.That(uncertainty).IsGreaterThan(StartProbe.MaximumUncertainty);
    }

    [Test]
    public async Task A_process_that_the_first_look_finds_may_have_started_when_it_was_asked_for()
    {
        var time = new FakeTimeProvider();
        var before = time.GetTimestamp();
        time.Advance(TimeSpan.FromMilliseconds(50));

        var (_, start, uncertainty) = StartProbe.WaitForStart(() => "42", before, time, CancellationToken.None);

        await Assert.That(start).IsEqualTo(before);
        await Assert.That(uncertainty).IsEqualTo(TimeSpan.FromMilliseconds(50));
    }

    [Test]
    public async Task A_server_that_Docker_starts_after_a_minute_is_still_measured()
    {
        var time = new FakeTimeProvider();
        var before = time.GetTimestamp();

        var (processId, _, _) = StartProbe.WaitForStart(
            () =>
            {
                time.Advance(TimeSpan.FromSeconds(1));
                return time.GetElapsedTime(before) > TimeSpan.FromMinutes(1) ? "42" : null;
            },
            before,
            time,
            CancellationToken.None);

        await Assert.That(processId).IsEqualTo("42");
    }

    [Test]
    public async Task A_server_that_never_starts_ends_the_wait()
    {
        var time = new FakeTimeProvider();
        var before = time.GetTimestamp();

        await Assert.That(() =>
        {
            StartProbe.WaitForStart(
                () =>
                {
                    time.Advance(TimeSpan.FromSeconds(1));
                    return null;
                },
                before,
                time,
                CancellationToken.None);
        }).Throws<TimeoutException>();

        await Assert.That(time.GetElapsedTime(before)).IsEqualTo(StartProbe.StartLimit);
    }
}
