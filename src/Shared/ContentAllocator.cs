using System.Buffers;

namespace Route127.Buffers;

/// <summary>Allocates arrays for the content of messages, which is most of what the server allocates.</summary>
/// <remarks>
/// It tries once more when the server is out of memory. At the heap limit, .NET collects before it gives up. If it had no free
/// region to compact into, it only sweeps, and then throws without looking at what the sweep has freed. docs/performance.md
/// explains this. This file is compiled into every library that needs it.
/// </remarks>
internal static class ContentAllocator
{
    /// <summary>Returns a new array of exactly this length, with undefined content.</summary>
    public static byte[] Allocate(int length) => TryTwice(length, static size => GC.AllocateUninitializedArray<byte>(size));

    /// <summary>Returns an array of at least this length from the shared pool, which allocates one when it has none.</summary>
    public static byte[] Rent(int length) => TryTwice(length, static size => ArrayPool<byte>.Shared.Rent(size));

    /// <summary>Takes the allocation as a parameter only so that tests can make it fail.</summary>
    internal static byte[] TryTwice(int length, Func<int, byte[]> allocate)
    {
        try
        {
            return allocate(length);
        }
        catch (OutOfMemoryException)
        {
            // The second attempt is outside this block, so that it does not run while the exception is handled.
        }

        return allocate(length);
    }
}
