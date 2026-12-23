using Route127.Tests.Shared;
using Route127.Tests.Shared.Fuzzing;

[assembly: HangLimit]

namespace Route127.Tests.Shared;

/// <summary>Fails a test that hangs, so that the run names it and ends. This is the limit of every test without its own.</summary>
/// <remarks>
/// TUnit stops waiting for a test that ignores the cancellation, also when it blocks its thread. That thread continues until
/// the process ends, which is when the other tests are done. A test that measures the allocations of all threads can fail
/// because of it, so look at the test that timed out first.
/// </remarks>
internal sealed class HangLimitAttribute() : TimeoutAttribute(Milliseconds)
{
    /// <summary>
    /// The slowest tests take less than a minute, but several times longer when other work keeps every core busy. A CI job of
    /// 15 minutes, which needs about one for everything else, has time for two hangs in a row.
    /// </summary>
    private const int Base = 5 * 60_000;

    /// <summary>The limit. The nightly fuzz tests get the time that they are told to run as well.</summary>
    public static int Milliseconds => checked(Base + (int)FuzzSettings.Duration.GetValueOrDefault().TotalMilliseconds);
}
