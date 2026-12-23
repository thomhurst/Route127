namespace Route127.Azure.Broker.Tests;

internal static class Heap
{
    /// <remarks>
    /// Not <see cref="GC.GetTotalMemory"/>: on .NET 10.0.16 it gives 200 bytes for a string for which 104 were allocated.
    /// </remarks>
    public static long GetLiveBytes()
    {
        GC.Collect();
        var info = GC.GetGCMemoryInfo(GCKind.FullBlocking);
        return info.HeapSizeBytes - info.FragmentedBytes;
    }
}
