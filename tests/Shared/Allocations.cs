namespace Route127.Tests.Shared;

/// <summary>Measures how much memory code allocates.</summary>
internal static class Allocations
{
    /// <summary>Returns the bytes that 1,000 calls allocate on this thread, after one call to warm up.</summary>
    /// <remarks>
    /// This is exact only while concurrent garbage collection is off, as <c>tests/Directory.Build.props</c> sets it.
    /// The runtime counts a thread's whole allocation buffer, up to 8 KB, when the thread gets it, and
    /// <see cref="GC.GetAllocatedBytesForCurrentThread"/> subtracts the part that is still unused. When a background
    /// collection finishes marking, it takes the buffers away without correcting that count, so the unused part looks
    /// allocated. A blocking collection does correct it. See <c>void_allocation</c> and <c>fix_allocation_context</c>:
    /// https://github.com/dotnet/runtime/blob/v11.0.1/src/coreclr/gc/allocation.cpp#L1074-L1165
    /// </remarks>
    public static long Measure(Action action)
    {
        action();

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 1000; i++)
        {
            action();
        }

        return GC.GetAllocatedBytesForCurrentThread() - before;
    }
}
