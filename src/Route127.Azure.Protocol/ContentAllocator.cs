namespace Route127.Azure.Protocol;

/// <summary>Allocates the content of messages, which is most of what the server allocates.</summary>
internal static class ContentAllocator
{
    public static byte[] Allocate(int length) => Allocate(length, static size => GC.AllocateUninitializedArray<byte>(size));

    /// <summary>Tries once more when the server is out of memory.</summary>
    /// <remarks>
    /// At the heap limit, .NET collects before it gives up. If it had no free region to compact into, it only sweeps, and then
    /// throws without looking at what the sweep has freed. docs/performance.md explains this.
    /// </remarks>
    internal static byte[] Allocate(int length, Func<int, byte[]> allocate)
    {
        try
        {
            return allocate(length);
        }
        catch (OutOfMemoryException)
        {
            return allocate(length);
        }
    }
}
