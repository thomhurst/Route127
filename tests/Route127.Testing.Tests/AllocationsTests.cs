using System.Runtime;
using Route127.Tests.Shared;

namespace Route127.Testing.Tests;

public class AllocationsTests
{
    private static object? _sink;

    [Test]
    public async Task Reports_code_that_allocates_on_every_call()
    {
        // The smallest object is 24 bytes on a 64-bit runtime.
        await Assert.That(Allocations.Measure(() => Volatile.Write(ref _sink, new object()))).IsEqualTo(24 * 1000);
    }

    [Test]
    public async Task Reports_code_that_allocates_on_one_call()
    {
        var calls = 0;
        await Assert.That(Allocations.Measure(() =>
        {
            if (++calls == 500)
            {
                Volatile.Write(ref _sink, new object());
            }
        })).IsEqualTo(24);
    }

    [Test]
    public async Task Reports_nothing_for_code_that_does_not_allocate()
    {
        var calls = 0;
        await Assert.That(Allocations.Measure(() => calls++)).IsEqualTo(0);
    }

    [Test]
    public async Task Runs_without_concurrent_garbage_collection()
    {
        // A background collection makes the measurements wrong. Batch is the mode when it is off.
        await Assert.That(GCSettings.LatencyMode).IsEqualTo(GCLatencyMode.Batch);
    }
}
