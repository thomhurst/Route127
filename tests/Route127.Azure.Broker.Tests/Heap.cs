using System.Runtime.CompilerServices;

namespace Route127.Azure.Broker.Tests;

internal static class Heap
{
    /// <remarks>
    /// Not <see cref="GC.GetTotalMemory"/>: on .NET 10.0.16 it gives 200 bytes for a string for which 104 were allocated.
    /// Compare two readings only inside <see cref="HoldFinalizers"/>.
    /// </remarks>
    public static long GetLiveBytes()
    {
        // Compacting, because two readings of the same heap can otherwise differ by more than 1 MB.
        GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
        var info = GC.GetGCMemoryInfo(GCKind.FullBlocking);
        return info.HeapSizeBytes - info.FragmentedBytes;
    }

    /// <summary>Blocks the finalizer thread until the result is disposed, so that only the measured code changes the heap.</summary>
    /// <remarks>
    /// After a full collection, that thread also trims <see cref="System.Buffers.ArrayPool{T}.Shared"/>, which drops the arrays
    /// that nobody rented for some seconds. LINQ rents from it, so an earlier test can leave an array of more than 2 MB. When
    /// that goes between two readings, the growth is too small by as much. See <c>Trim</c>:
    /// https://github.com/dotnet/runtime/blob/v11.0.1/src/libraries/System.Private.CoreLib/src/System/Buffers/SharedArrayPool.cs
    /// </remarks>
    public static IDisposable HoldFinalizers()
    {
        var hold = new Hold();
        Abandon(hold);
        GC.Collect();
        hold.Started.Wait();
        return hold;
    }

    // Not inlined, so that no local of the caller keeps the object alive.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void Abandon(Hold hold) => _ = new Blocker(hold);

    private sealed class Hold : IDisposable
    {
        public ManualResetEventSlim Started { get; } = new();

        public ManualResetEventSlim Ended { get; } = new();

        public void Dispose() => Ended.Set();
    }

    private sealed class Blocker(Hold hold)
    {
        ~Blocker()
        {
            hold.Started.Set();
            hold.Ended.Wait();
        }
    }
}
