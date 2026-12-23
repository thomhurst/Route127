namespace Route127.Bench.Load;

/// <summary>
/// Starts operations at a fixed rate. Every operation has an intended time from the clock, and latency is measured from
/// that time. When the server stalls, the operations that had to wait therefore show the wait. Measuring from the time
/// of the real send would hide it, which is known as coordinated omission.
/// </summary>
/// <param name="slots">The most operations in flight. An operation that waits for a slot counts as late.</param>
/// <param name="admit">Waits until the server may be given another operation. That wait counts as late too.</param>
/// <param name="wait">Waits until a timestamp of <paramref name="time"/>.</param>
internal sealed class OpenLoop(TimeProvider time, int slots, Func<CancellationToken, Task> admit, Func<long, CancellationToken, ValueTask> wait)
{
    /// <summary>An operation that starts later than this after its intended time is reported.</summary>
    public static readonly TimeSpan LateAfter = TimeSpan.FromMilliseconds(1);

    private long _late;

    /// <summary>How many operations started late.</summary>
    public long Late => Interlocked.Read(ref _late);

    /// <summary>
    /// Calls <paramref name="send"/> with the intended timestamp of each operation until the next one would be at or
    /// after <paramref name="end"/>, or <paramref name="stop"/> is cancelled. Then waits for the running operations.
    /// </summary>
    /// <param name="countLateFrom">Operations intended before this timestamp are warm-up, and do not count as late.</param>
    public async Task RunAsync(
        long start,
        long countLateFrom,
        long end,
        double operationsPerSecond,
        Func<long, Task> send,
        CancellationToken stop,
        CancellationToken cancellationToken)
    {
        // At a high rate, nothing below may yield for the whole run. The caller has work to do at the start of the measurement.
        await Task.Yield();

        using var stopWaiting = CancellationTokenSource.CreateLinkedTokenSource(stop, cancellationToken);
        using var free = new SemaphoreSlim(slots);
        var running = new List<Task>();
        try
        {
            for (long index = 0; !stop.IsCancellationRequested; index++)
            {
                // Calculated from the index each time, so that rounding errors do not add up.
                var intended = start + (long)(index * (time.TimestampFrequency / operationsPerSecond));
                if (intended >= end)
                {
                    break;
                }

                try
                {
                    await wait(intended, stopWaiting.Token);
                    await free.WaitAsync(stopWaiting.Token);
                    await admit(stopWaiting.Token);
                }
                catch (OperationCanceledException) when (stop.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
                {
                    // At a low rate, the next operation can be minutes away.
                    break;
                }

                running.Add(SendOneAsync(intended));
                if (running.Count >= slots * 2)
                {
                    // A failed operation stays, so that its error is thrown at the end. The caller must cancel stop when an
                    // operation fails, or the failed ones would add up.
                    running.RemoveAll(task => task.IsCompletedSuccessfully);
                }
            }
        }
        finally
        {
            // Also after an error or a cancellation, because the running operations still use the semaphore. Their own
            // errors must not replace the one that ended the loop.
            await Task.WhenAll(running).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        await Task.WhenAll(running);

        async Task SendOneAsync(long intended)
        {
            // Leaves the scheduling loop, so that the work of one send does not delay the next one.
            await Task.Yield();
            try
            {
                if (intended >= countLateFrom && time.GetElapsedTime(intended) > LateAfter)
                {
                    Interlocked.Increment(ref _late);
                }

                await send(intended);
            }
            finally
            {
                free.Release();
            }
        }
    }

    /// <summary>
    /// Waits on the real clock. Timers are only accurate to a millisecond or more, so the last part is a busy wait. It
    /// costs up to one CPU of the client.
    /// </summary>
    public static async ValueTask WaitPreciselyAsync(long timestamp, CancellationToken cancellationToken)
    {
        var time = TimeProvider.System;
        var busyWait = TimeSpan.FromMilliseconds(2);
        while (true)
        {
            var remaining = time.GetElapsedTime(time.GetTimestamp(), timestamp);
            if (remaining <= TimeSpan.Zero)
            {
                return;
            }

            if (remaining > busyWait)
            {
                await Task.Delay(remaining - busyWait, cancellationToken);
            }
            else
            {
                Thread.SpinWait(20);
            }
        }
    }
}
