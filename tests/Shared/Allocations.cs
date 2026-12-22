namespace Route127.Tests.Shared;

/// <summary>Measures how much memory code allocates.</summary>
internal static class Allocations
{
    /// <summary>Returns the bytes that 1,000 calls allocate on this thread, after one call to warm up.</summary>
    /// <remarks>
    /// This is the smallest of up to five measurements. While other tests run, a single one sometimes counts a few
    /// kilobytes that the code did not allocate. What the code does allocate is in every measurement.
    /// The cause is not known yet: https://github.com/thomhurst/Route127/issues/89
    /// </remarks>
    public static long Measure(Action action)
    {
        action();

        var smallest = long.MaxValue;
        for (var attempt = 0; attempt < 5 && smallest > 0; attempt++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            for (var i = 0; i < 1000; i++)
            {
                action();
            }

            smallest = Math.Min(smallest, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        return smallest;
    }
}
