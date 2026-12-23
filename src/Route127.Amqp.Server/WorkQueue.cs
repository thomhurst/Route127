namespace Route127.Amqp.Server;

/// <summary>Queues work on the thread pool for callers that can hold a lock and cannot handle an exception.</summary>
internal static class WorkQueue
{
    /// <summary>
    /// Queues an item. Returns false when there was no memory for that. The item itself is not copied, but a queue of the thread
    /// pool that is full has to grow. The pool has a queue for each thread and one for all, so this tries both.
    /// </summary>
    public static bool TryQueue(IThreadPoolWorkItem item, bool preferLocal)
    {
        try
        {
            return ThreadPool.UnsafeQueueUserWorkItem(item, preferLocal);
        }
        catch (OutOfMemoryException)
        {
            // The second attempt is outside this block, so that it does not run while the exception is handled.
        }

        try
        {
            return ThreadPool.UnsafeQueueUserWorkItem(item, !preferLocal);
        }
        catch (OutOfMemoryException)
        {
            return false;
        }
    }
}
