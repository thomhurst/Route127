using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Amqp.Server.Tests;

/// <summary>A pipe forgets who waits when its scheduler has no memory for a work item. The connection has to go on.</summary>
public class PipeWaitTests
{
    private static TimeSpan HangLimit => TestWait.Limit;

    // Half of the idle timeout in the open frame below. The timer of the connection rings then.
    private static readonly TimeSpan HeartbeatInterval = TimeSpan.FromSeconds(15);

    [Test]
    public async Task Lost_read_ends_when_it_is_tried_again()
    {
        var scheduler = new FailingPipeScheduler();
        var pipe = new Pipe(new PipeOptions(readerScheduler: scheduler));
        var hasMemory = false;
        var reads = PipeWait.ForReads(pipe.Reader, item => hasMemory && ThreadPool.UnsafeQueueUserWorkItem(item, preferLocal: false));
        var read = AwaitAsync(reads, pipe.Reader.ReadAsync());
        await Assert.That(reads.Retry()).IsTrue();

        scheduler.FailNext();
        await Assert.That(pipe.Reader.CancelPendingRead).Throws<OutOfMemoryException>();

        // The pipe itself has forgotten the reader.
        pipe.Reader.CancelPendingRead();
        await pipe.Writer.WriteAsync(new byte[] { 1 });
        await Assert.That(reads.Retry()).IsFalse();
        await Assert.That(read.IsCompleted).IsFalse();

        hasMemory = true;
        await Assert.That(reads.Retry()).IsTrue();
        var result = await read.WaitAsync(HangLimit);
        await Assert.That(result.IsCanceled).IsTrue();
        await Assert.That(result.Buffer.Length).IsEqualTo(1);
    }

    // The pipe and the retry can both run, in any order, and the later one can come during the next read.
    [Test]
    public async Task Late_call_does_not_end_the_next_read()
    {
        var scheduler = new FailingPipeScheduler();
        var pipe = new Pipe(new PipeOptions(readerScheduler: scheduler));
        var queued = new List<IThreadPoolWorkItem>();
        var reads = PipeWait.ForReads(pipe.Reader, item =>
        {
            queued.Add(item);
            return true;
        });
        var first = AwaitAsync(reads, pipe.Reader.ReadAsync());
        scheduler.FailNext();
        await Assert.That(pipe.Reader.CancelPendingRead).Throws<OutOfMemoryException>();
        reads.Retry();
        reads.Retry();
        queued[0].Execute();
        pipe.Reader.AdvanceTo((await first.WaitAsync(HangLimit)).Buffer.Start);

        var second = AwaitAsync(reads, pipe.Reader.ReadAsync());
        queued[1].Execute();
        await Assert.That(second.IsCompleted).IsFalse();

        await pipe.Writer.WriteAsync(new byte[] { 1 });
        await Assert.That((await second.WaitAsync(HangLimit)).Buffer.Length).IsEqualTo(1);
    }

    // The data comes after the check for it and before the pipe knows who waits. The pipe then calls the scheduler at once.
    [Test]
    [Arguments(false, true)]
    [Arguments(true, true)]
    [Arguments(true, false)]
    public async Task Read_that_ends_before_the_pipe_knows_who_waits_is_not_lost(bool fails, bool hasMemory)
    {
        var scheduler = new FailingPipeScheduler();
        var pipe = new Pipe(new PipeOptions(readerScheduler: fails ? scheduler : PipeScheduler.Inline));
        var reads = PipeWait.ForReads(pipe.Reader, item => hasMemory && ThreadPool.UnsafeQueueUserWorkItem(item, preferLocal: false));
        var wait = reads.WaitAsync(pipe.Reader.ReadAsync()).ConfigureAwait(false).GetAwaiter();
        await pipe.Writer.WriteAsync(new byte[] { 1 });
        var calls = 0;
        var isCalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        scheduler.FailNext();

        wait.UnsafeOnCompleted(() =>
        {
            Interlocked.Increment(ref calls);
            isCalled.TrySetResult();
        });

        await isCalled.Task.WaitAsync(HangLimit);
        await Assert.That(wait.GetResult().Buffer.Length).IsEqualTo(1);
        await Assert.That(reads.Retry()).IsTrue();
        await Assert.That(calls).IsEqualTo(1);
    }

    // The thread pool needs memory for a delegate, but not for an async method. The pipe must get the second.
    [Test]
    public async Task Waiting_for_data_and_getting_it_allocates_nothing()
    {
        var pipe = new Pipe();
        var reads = PipeWait.ForReads(pipe.Reader, queue: null);
        var isRead = new SemaphoreSlim(0);
        var reading = ReadToEndAsync();
        var allocated = long.MaxValue;

        // The first rounds also create the watcher and load code, and a queue of the thread pool can grow in any of them. An
        // allocation for each wait would be in all of them.
        for (var i = 0; i < 5; i++)
        {
            pipe.Writer.GetMemory(1);
            pipe.Writer.Advance(1);
            await Eventually.IsTrueAsync(() => reads.IsWaiting);
            var before = GC.GetAllocatedBytesForCurrentThread();
            var flush = pipe.Writer.FlushAsync();
            allocated = Math.Min(allocated, GC.GetAllocatedBytesForCurrentThread() - before);
            await flush;
            await Assert.That(await isRead.WaitAsync(HangLimit)).IsTrue();
        }

        await Assert.That(allocated).IsEqualTo(0);
        await pipe.Writer.CompleteAsync();
        await reading.WaitAsync(HangLimit);

        async Task ReadToEndAsync()
        {
            while (true)
            {
                var result = await reads.WaitAsync(pipe.Reader.ReadAsync()).ConfigureAwait(false);
                if (result.IsCompleted)
                {
                    return;
                }

                pipe.Reader.AdvanceTo(result.Buffer.End);
                isRead.Release();
            }
        }
    }

    // Whatever runs the reader, each byte must arrive once and in order, and the reader must never run twice.
    [Test]
    public async Task Retries_at_any_moment_do_no_harm()
    {
        const int Count = 20_000;
        var pipe = new Pipe();
        var reads = PipeWait.ForReads(pipe.Reader, queue: null);
        var isOver = false;
        var retrying = Task.Run(() =>
        {
            while (!Volatile.Read(ref isOver))
            {
                reads.Retry();
                pipe.Reader.CancelPendingRead();
            }
        });
        var writing = Task.Run(async () =>
        {
            for (var i = 0; i < Count; i++)
            {
                await pipe.Writer.WriteAsync(new[] { (byte)i });
            }

            await pipe.Writer.CompleteAsync();
        });

        var received = await ReadAllAsync().WaitAsync(HangLimit);
        Volatile.Write(ref isOver, true);
        await Task.WhenAll(retrying, writing).WaitAsync(HangLimit);

        await Assert.That(received).IsEqualTo(Count);

        async Task<int> ReadAllAsync()
        {
            var count = 0;
            var readers = 0;
            while (true)
            {
                var result = await reads.WaitAsync(pipe.Reader.ReadAsync()).ConfigureAwait(false);
                if (Interlocked.Increment(ref readers) != 1)
                {
                    throw new InvalidOperationException("Two threads run the reader.");
                }

                foreach (var segment in result.Buffer)
                {
                    foreach (var value in segment.ToArray())
                    {
                        if (value != (byte)count++)
                        {
                            throw new InvalidOperationException("A byte is missing.");
                        }
                    }
                }

                Interlocked.Decrement(ref readers);
                pipe.Reader.AdvanceTo(result.Buffer.End);
                if (result.IsCompleted)
                {
                    return count;
                }
            }
        }
    }

    [Test]
    public async Task Error_of_the_client_reaches_the_reader()
    {
        var pipe = new Pipe();
        var read = AwaitAsync(PipeWait.ForReads(pipe.Reader, queue: null), pipe.Reader.ReadAsync());

        await pipe.Writer.CompleteAsync(new IOException("lost"));

        await Assert.That(() => read.WaitAsync(HangLimit)).Throws<IOException>().WithMessage("lost");
    }

    // TLS uses the reader of a stream. Its operations go into a pool, so nobody else may look at them.
    [Test]
    public async Task Reader_of_a_stream_is_left_alone()
    {
        var pipe = new Pipe();
        var reader = PipeReader.Create(pipe.Reader.AsStream());
        var reads = PipeWait.ForReads(reader, _ => throw new InvalidOperationException("Nothing can be lost."));
        var read = AwaitAsync(reads, reader.ReadAsync());

        await Assert.That(reads.Retry()).IsTrue();
        await pipe.Writer.WriteAsync(new byte[] { 1 });

        await Assert.That((await read.WaitAsync(HangLimit)).Buffer.Length).IsEqualTo(1);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Connection_goes_on_when_a_wake_of_its_read_loop_was_lost(bool hasMemoryAgainAtOnce)
    {
        var scheduler = new FailingPipeScheduler();
        var hasMemory = true;
        var sessions = new ConcurrentQueue<AmqpSession>();
        var connection = await TestConnection.OpenAsync(
            session =>
            {
                sessions.Enqueue(session);
                return TestConnection.RefuseLinks(session);
            },
            open: Frames.Open(idleTimeOut: 30_000),
            wakeQueue: item => Volatile.Read(ref hasMemory) && ThreadPool.UnsafeQueueUserWorkItem(item, preferLocal: false),
            readScheduler: scheduler);
        await connection.SendAsync(Frames.Begin());
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);
        Volatile.Write(ref hasMemory, hasMemoryAgainAtOnce);
        scheduler.FailNext();

        // A wake can get lost only while the read loop waits.
        await Eventually.IsTrueAsync(() =>
        {
            sessions.Single().OnOutOfMemory(new OutOfMemoryException());
            return scheduler.Failures > 0;
        });
        if (!hasMemoryAgainAtOnce)
        {
            // Still none when the timer rings, so that tries again after a second.
            connection.Clock.Advance(HeartbeatInterval);
            Volatile.Write(ref hasMemory, true);
            connection.Clock.Advance(TimeSpan.FromSeconds(1));
        }

        await SkipToAsync(connection, AmqpDescriptor.End);
        await connection.SendAsync(Frames.Begin(channel: 1));
        await SkipToAsync(connection, AmqpDescriptor.Begin);
        await connection.SendAsync(Frames.Close());
        await SkipToAsync(connection, AmqpDescriptor.Close);
        await connection.WaitForCompletionAsync();
    }

    // Kestrel closes a connection when this happens. The read loop then has to notice that.
    [Test]
    public async Task Connection_goes_on_when_the_transport_has_lost_its_read_loop_with_new_data()
    {
        var scheduler = new FailingPipeScheduler();
        var connection = await TestConnection.OpenAsync(open: Frames.Open(idleTimeOut: 30_000), readScheduler: scheduler);
        scheduler.FailNext();
        while (scheduler.Failures == 0)
        {
            try
            {
                await connection.SendAsync(Frames.Heartbeat);
                await Task.Yield();
            }
            catch (OutOfMemoryException)
            {
                // The data is in the pipe, but the read loop does not know that.
            }
        }

        await connection.SendAsync(Frames.Begin());
        connection.Clock.Advance(HeartbeatInterval);

        await SkipToAsync(connection, AmqpDescriptor.Begin);
        connection.Disconnect();
        await connection.WaitForCompletionAsync();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Lost_writer_goes_on_when_it_is_woken_again(bool isAborted)
    {
        var scheduler = new FailingPipeScheduler();
        var hasMemory = false;
        var pipe = new Pipe(new PipeOptions(writerScheduler: scheduler, pauseWriterThreshold: 1, resumeWriterThreshold: 1));
        var outbox = new ConnectionOutbox(TimeProvider.System, new FakeMemoryBudget(), () => { }, NullLogger.Instance, "c1", item =>
            hasMemory && ThreadPool.UnsafeQueueUserWorkItem(item, preferLocal: false));

        // The writer waits in its first flush when the call returns.
        outbox.SendBytes("first"u8);
        var writer = outbox.RunWriterAsync(pipe.Writer);
        scheduler.FailNext();
        if (isAborted)
        {
            outbox.Abort();
        }
        else
        {
            await Assert.That(async () => pipe.Reader.AdvanceTo((await pipe.Reader.ReadAsync()).Buffer.End)).Throws<OutOfMemoryException>();
        }

        await Assert.That(scheduler.Failures).IsEqualTo(1);
        await Assert.That(outbox.RetryLostWake()).IsFalse();
        await Assert.That(writer.IsCompleted).IsFalse();

        hasMemory = true;
        await Assert.That(outbox.RetryLostWake()).IsTrue();
        if (!isAborted)
        {
            outbox.SendBytes("second"u8);
            var result = await pipe.Reader.ReadAsync().AsTask().WaitAsync(HangLimit);
            await Assert.That(Encoding.ASCII.GetString(result.Buffer)).IsEqualTo("second");
            pipe.Reader.AdvanceTo(result.Buffer.End);
            outbox.Complete();
        }

        await Assert.That(await writer.WaitAsync(HangLimit)).IsNull();
    }

    private static async Task<ReadResult> AwaitAsync(PipeWait<ReadResult> reads, ValueTask<ReadResult> read) =>
        await reads.WaitAsync(read).ConfigureAwait(false);

    /// <summary>Reads up to a frame. Heartbeats can come before it.</summary>
    private static async Task SkipToAsync(TestConnection connection, ulong code)
    {
        while (true)
        {
            var frame = await connection.Received.ReadAsync();
            if (frame.Code == code)
            {
                return;
            }

            await Assert.That(frame.Code).IsEqualTo(0UL);
        }
    }
}
