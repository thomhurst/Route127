using System.Runtime.CompilerServices;

namespace Route127.Azure.Broker.Tests;

/// <remarks>Alone, because other tests would change the heap at the same time.</remarks>
[NotInParallel]
public class HeapTests
{
    private const int Size = 10_000_000;

    /// <summary>The shared array pool drops its arrays in the same way, but only after some seconds.</summary>
    [Test]
    public async Task Memory_that_a_finalizer_releases_does_not_change_the_growth()
    {
        var cache = new Cache { Array = new byte[Size] };
        long growth;
        bool isKept;
        using (Heap.HoldFinalizers())
        {
            var before = Heap.GetLiveBytes();
            ReleaseWhenCollected(cache);
            growth = Heap.GetLiveBytes() - before;
            isKept = cache.Array is not null;
        }

        GC.WaitForPendingFinalizers();

        await Assert.That(isKept).IsTrue();
        await Assert.That(Math.Abs(growth)).IsLessThan(Size / 10);
        await Assert.That(cache.Array).IsNull();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void ReleaseWhenCollected(Cache cache) => _ = new Releaser(cache);

    private sealed class Cache
    {
        public byte[]? Array { get; set; }
    }

    private sealed class Releaser(Cache cache)
    {
        ~Releaser() => cache.Array = null;
    }
}
